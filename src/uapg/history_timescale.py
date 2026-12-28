"""
Модуль историзации OPC UA с использованием TimescaleDB

Новая архитектура: единые таблицы для всех переменных и событий вместо
создания отдельных таблиц для каждой переменной. Данные размещаются в
настраиваемой схеме с поддержкой TimescaleDB для временных рядов.
"""

import base64
import json
import hashlib
import asyncio
import random
import logging
import socket
import time
import importlib.metadata as importlib_metadata
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, List, Optional, Tuple, Union, Dict, Callable, Coroutine

import asyncpg
from asyncua import ua
from asyncua.server.history import HistoryStorageInterface
from asyncua.ua.ua_binary import variant_from_binary, variant_to_binary

# Импорт для работы с зашифрованной конфигурацией
from .db_manager import DatabaseManager
from .history_spool import HistorySpool
from .maintenance.online_indexes import (
    CORE_INDEX_SPECS,
    OBSOLETE_INDEX_SPECS,
    find_index_spec,
)
from .read_continuation import ReadContinuation, ReadContinuationStore, ReadWindow
from .status_code import decode_status, status_from_datavalue

# Окно поиска последнего значения в истории по умолчанию. Это единственный рычаг,
# который реально сокращает работу на hypertable: предикат по времени отсекает чанки,
# а равенство по variable_id внутри LATERAL — нет (замер на стенде: 5340 проб индекса
# на переменную без истории, с окном 7 суток — 256; см. doc/last-values-startup-timeout.md).
DEFAULT_LAST_VALUES_LOOKBACK = timedelta(days=7)

# Метка «аргумент не передан»: явный history_lookback=None означает «вся история»
# и должен отличаться от умолчания конструктора.
_LOOKBACK_UNSET: Any = object()

# Правильный буфер для побайтного чтения в variant_from_binary
class Buffer:
    def __init__(self, data: bytes) -> None:
        self._data = data
        self._pos = 0
    
    def read(self, n: int) -> bytes:
        chunk = self._data[self._pos:self._pos + n]
        self._pos += n
        return chunk
    
    def copy(self, *args, **kwargs) -> 'Buffer':
        return Buffer(self._data[self._pos:])
    
    def skip(self, n: int) -> None:
        self._pos += n

# Импорт для работы с событиями
from asyncua.common.events import Event

# Импорт фильтрации событий
from .event_filter import apply_event_filter


@dataclass
class VariableWriteItem:
    """
    Элемент очереди на запись значения переменной.
    Используется HistoryWriteBuffer для батчевой записи.
    """
    variable_id: int
    node_id_str: str
    source_timestamp: datetime
    server_timestamp: datetime
    # Уже закодированное значение для колонки (см. uapg.status_code):
    # в буфер приходит знаковая проекция UInt32, а не сырой статус.
    status_code: int
    variant_type: int
    variant_binary: bytes
    group_key: str
    datavalue: ua.DataValue
    future: Optional[asyncio.Future] = None


@dataclass
class EventWriteItem:
    """
    Элемент очереди на запись события.
    Используется HistoryWriteBuffer для батчевой записи.
    """
    source_db_id: int
    event_type_id: int
    event_timestamp: datetime
    event_data_json: str
    group_key: str
    future: Optional[asyncio.Future] = None


def _empty_timing_stats() -> Dict[str, float]:
    return {
        "count": 0,
        "total_ms": 0.0,
        "last_ms": 0.0,
        "max_ms": 0.0,
        "avg_ms": 0.0,
    }


DEFAULT_DROP_LOG_INTERVAL_SEC = 60.0
DEFAULT_WORKER_RESTART_MAX_BACKOFF_SEC = 30.0
DEFAULT_FLUSH_TIMEOUT_SEC = 120.0
DEFAULT_WORKER_STALL_TIMEOUT_SEC = 300.0
DEFAULT_DB_APPLICATION_NAME = "uapg-history"
DEFAULT_READ_MAX_RESPONSE_ROWS = 1000
# Столько раз страница событий до-набирается, если EventFilter отбросил часть выборки.
# То же число, что MAX_REFILL_ITERATIONS в v2/event_store.py.
EVENT_READ_MAX_REFILL_ITERATIONS = 5


def _observe_timing(stats: Dict[str, float], duration_ms: float) -> None:
    count = int(stats.get("count", 0)) + 1
    total = float(stats.get("total_ms", 0.0)) + duration_ms
    stats["count"] = count
    stats["total_ms"] = total
    stats["last_ms"] = duration_ms
    stats["max_ms"] = max(float(stats.get("max_ms", 0.0)), duration_ms)
    stats["avg_ms"] = total / count if count else 0.0


class HistoryWriteBuffer:
    """
    Универсальный буфер для батчевой записи значений в БД.

    Не знает о структуре таблиц — только управляет очередью, пакетированием
    и вызовом переданной функции flush_func.
    """

    def __init__(
        self,
        name: str,
        logger: logging.Logger,
        max_batch_size: int,
        max_batch_interval_sec: float,
        queue_max_size: int,
        durability_mode: str,
        flush_func: Callable[[List[Any]], Coroutine[Any, Any, None]],
        drop_log_interval_sec: float = DEFAULT_DROP_LOG_INTERVAL_SEC,
        worker_restart_max_backoff_sec: float = DEFAULT_WORKER_RESTART_MAX_BACKOFF_SEC,
        flush_timeout_sec: float = DEFAULT_FLUSH_TIMEOUT_SEC,
        stall_timeout_sec: float = DEFAULT_WORKER_STALL_TIMEOUT_SEC,
        spool: Optional[HistorySpool] = None,
    ) -> None:
        self._name = name
        self._logger = logger.getChild(f"buffer.{name}") if logger else logging.getLogger(f"HistoryWriteBuffer.{name}")
        self._max_batch_size = max(1, int(max_batch_size))
        self._max_batch_interval_sec = max(0.01, float(max_batch_interval_sec))
        self._durability_mode = durability_mode or "async"
        self._flush_func = flush_func
        self._spool = spool
        # maxsize=0 означает неограниченную очередь
        self._queue: "asyncio.Queue[Any]" = asyncio.Queue(maxsize=max(0, int(queue_max_size)))
        self._task: Optional[asyncio.Task] = None
        self._stopped = False
        self._stats: Dict[str, Any] = self._new_stats()
        # Надзор за воркером
        self._ever_started = False
        self._worker_exit_reason: str = ""
        self._worker_restarts_total = 0
        self._worker_restart_attempt = 0
        self._worker_restart_max_backoff_sec = max(1.0, float(worker_restart_max_backoff_sec))
        self._restart_handle: Optional[asyncio.TimerHandle] = None
        self._last_flush_monotonic: Optional[float] = None
        self._last_enqueue_monotonic: Optional[float] = None
        # Ограничение и надзор за самим флашем: воркер может быть жив и при этом
        # висеть в await к БД, и тогда обычной проверки task.done() недостаточно.
        self._flush_timeout_sec = max(0.0, float(flush_timeout_sec))
        self._stall_timeout_sec = max(0.0, float(stall_timeout_sec))
        self._flush_started_monotonic: Optional[float] = None
        self._worker_stall_restarts_total = 0
        # Ограничение частоты лога об отбрасывании
        self._drop_log_interval_sec = max(0.0, float(drop_log_interval_sec))
        self._drop_log_last_monotonic: Optional[float] = None
        self._drops_since_last_log = 0

    @staticmethod
    def _new_stats() -> Dict[str, Any]:
        return {
            "enqueue_attempts_total": 0,
            "enqueued_total": 0,
            "dropped_total": 0,
            "flushed_items_total": 0,
            "flush_batches_total": 0,
            "last_batch_size": 0,
            "max_batch_size_seen": 0,
            "flush_errors_total": 0,
            "spool_errors_total": 0,
            "flush_timeouts_total": 0,
            "flush_dropped_items_total": 0,
            "last_flush_error": "",
            "flush_duration": _empty_timing_stats(),
        }

    def get_stats(self) -> Dict[str, Any]:
        queue_size = self._spool.size if self._spool else self._queue.qsize()
        queue_max_size = 0 if self._spool else self._queue.maxsize
        fill_ratio = (queue_size / queue_max_size) if queue_max_size > 0 else 0.0
        flush_duration = dict(self._stats["flush_duration"])
        return {
            "queue_size": queue_size,
            "spool_enabled": self._spool is not None,
            "spool_errors_total": self._stats["spool_errors_total"],
            "queue_max_size": queue_max_size,
            "queue_fill_ratio": fill_ratio,
            "enqueue_attempts_total": int(self._stats["enqueue_attempts_total"]),
            "enqueued_total": int(self._stats["enqueued_total"]),
            "dropped_total": int(self._stats["dropped_total"]),
            "flushed_items_total": int(self._stats["flushed_items_total"]),
            "flush_batches_total": int(self._stats["flush_batches_total"]),
            "last_batch_size": int(self._stats["last_batch_size"]),
            "max_batch_size_seen": int(self._stats["max_batch_size_seen"]),
            "flush_errors_total": int(self._stats["flush_errors_total"]),
            "flush_timeouts_total": int(self._stats["flush_timeouts_total"]),
            "flush_dropped_items_total": int(self._stats["flush_dropped_items_total"]),
            "last_flush_error": str(self._stats["last_flush_error"]),
            "last_flush_duration_ms": float(flush_duration["last_ms"]),
            "max_flush_duration_ms": float(flush_duration["max_ms"]),
            "avg_flush_duration_ms": float(flush_duration["avg_ms"]),
            "total_flush_duration_ms": float(flush_duration["total_ms"]),
            # Надзор за воркером: worker_alive отличает мёртвый воркер от живого,
            # а seconds_since_last_flush — живого, но залипшего в ожидании БД.
            "worker_alive": self.is_worker_alive(),
            "worker_restarts_total": int(self._worker_restarts_total),
            "worker_stall_restarts_total": int(self._worker_stall_restarts_total),
            "last_worker_exit_reason": str(self._worker_exit_reason),
            "seconds_since_last_flush": self._seconds_since(self._last_flush_monotonic),
            "seconds_since_last_enqueue": self._seconds_since(self._last_enqueue_monotonic),
            "seconds_in_current_flush": self._seconds_since(self._flush_started_monotonic),
        }

    @staticmethod
    def _seconds_since(marker: Optional[float]) -> float:
        """-1 означает «ещё ни разу не было», иначе ноль был бы неотличим от свежего."""
        if marker is None:
            return -1.0
        return max(0.0, time.monotonic() - marker)

    def is_worker_alive(self) -> bool:
        return self._task is not None and not self._task.done()

    def reset_stats(self) -> None:
        self._stats = self._new_stats()

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stopped = False
            self._ever_started = True
            self._task = asyncio.create_task(self._worker(), name=f"HistoryWriteBuffer-{self._name}")
            self._task.add_done_callback(self._on_worker_done)
            self._logger.info(
                "HistoryWriteBuffer '%s' started (max_batch_size=%s, max_batch_interval_sec=%.3f, queue_max_size=%s, durability_mode=%s)",
                self._name,
                self._max_batch_size,
                self._max_batch_interval_sec,
                self._queue.maxsize,
                self._durability_mode,
            )

    def _on_worker_done(self, task: "asyncio.Task") -> None:
        """
        Воркер не должен завершаться, пока буфер не остановлен. Раньше такое
        завершение было полностью бесшумным: очередь переполнялась, и
        единственным следом оставался поток «queue is full».
        """
        if self._stopped or task is not self._task:
            return

        if task.cancelled():
            reason = "cancelled"
            self._logger.critical(
                "HistoryWriteBuffer '%s' worker was cancelled while buffer is running; restarting",
                self._name,
            )
        else:
            exc = task.exception()
            if exc is None:
                reason = "returned"
                self._logger.critical(
                    "HistoryWriteBuffer '%s' worker exited unexpectedly; restarting",
                    self._name,
                )
            else:
                reason = f"{type(exc).__name__}: {exc}"
                self._logger.critical(
                    "HistoryWriteBuffer '%s' worker died: %r; restarting",
                    self._name,
                    exc,
                    exc_info=exc,
                )

        self._worker_exit_reason = reason
        self._worker_restarts_total += 1
        self._worker_restart_attempt += 1
        delay = min(
            self._worker_restart_max_backoff_sec,
            float(2 ** min(self._worker_restart_attempt - 1, 16)),
        )

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self._logger.error(
                "HistoryWriteBuffer '%s' cannot schedule worker restart: no running loop",
                self._name,
            )
            return

        self._task = None
        self._restart_handle = loop.call_later(delay, self._restart_worker)
        self._logger.warning(
            "HistoryWriteBuffer '%s' worker restart scheduled in %.1fs (restarts=%d)",
            self._name,
            delay,
            self._worker_restarts_total,
        )

    def _restart_worker(self) -> None:
        self._restart_handle = None
        if self._stopped:
            return
        self.start()

    def ensure_worker_running(self) -> None:
        """Дешёвая проверка с пути записи: во время инцидента именно она замечает,
        что воркер умер, раньше любого внешнего мониторинга.

        Буфер, который ни разу не запускали, не поднимаем: это не авария, а
        сознательный выбор вызывающего кода."""
        if not self._ever_started or self._stopped:
            return
        if self.is_worker_alive():
            self._restart_if_stalled()
            return
        if self._restart_handle is not None:
            return
        self._logger.critical(
            "HistoryWriteBuffer '%s' worker is not running on enqueue path; starting it",
            self._name,
        )
        self.start()

    def _restart_if_stalled(self) -> None:
        """
        Живой воркер, застрявший в await к БД, — отдельный класс отказа: task.done()
        остаётся False, ошибок нет, а очередь тем временем переполняется. Единственный
        надёжный признак — флаш, который идёт дольше любого разумного времени.

        Отменяем задачу и сразу поднимаем новую, не дожидаясь завершения старой:
        её cleanup может висеть на том же мёртвом сокете.
        """
        if self._stall_timeout_sec <= 0:
            return
        started = self._flush_started_monotonic
        if started is None:
            return
        stuck_for = time.monotonic() - started
        if stuck_for < self._stall_timeout_sec:
            return

        stalled_task = self._task
        self._worker_stall_restarts_total += 1
        self._worker_exit_reason = f"stalled in flush for {stuck_for:.0f}s"
        self._logger.critical(
            "HistoryWriteBuffer '%s' worker is stuck in flush for %.0fs (queue=%d); "
            "cancelling and restarting it",
            self._name,
            stuck_for,
            self._queue.qsize(),
        )

        self._flush_started_monotonic = None
        self._task = None
        if stalled_task is not None:
            stalled_task.cancel()
        if self._restart_handle is not None:
            self._restart_handle.cancel()
            self._restart_handle = None
        self.start()

    async def stop(self) -> None:
        self._stopped = True
        if self._spool:
            self._spool.ready.set()
        if self._restart_handle is not None:
            self._restart_handle.cancel()
            self._restart_handle = None
        if self._task:
            # Даем воркеру возможность дописать оставшиеся элементы
            try:
                await asyncio.wait_for(self._task, timeout=self._max_batch_interval_sec * 2)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._task.cancel()
                try:
                    await self._task
                except asyncio.CancelledError:
                    pass
        if self._spool:
            await self._spool.close()

    async def enqueue(self, item: Any, sync: bool = False) -> None:
        """
        Добавление элемента в очередь.

        Если sync=True или durability_mode == 'sync', вызывающий ожидает завершения флаша.
        """
        future: Optional[asyncio.Future] = None
        sync_mode = sync or self._durability_mode == "sync"
        self._stats["enqueue_attempts_total"] += 1
        self._last_enqueue_monotonic = time.monotonic()
        self.ensure_worker_running()

        if self._spool is not None:
            try:
                future = await self._spool.append(item, sync_mode)
            except Exception:
                self._stats["spool_errors_total"] += 1
                self._logger.critical("Cannot persist %s in local history spool", self._name, exc_info=True)
                raise
            self._stats["enqueued_total"] += 1
            if future is not None:
                await future
            return

        if sync_mode:
            loop = asyncio.get_running_loop()
            future = loop.create_future()
            # Ожидается, что элемент поддерживает атрибут future
            setattr(item, "future", future)

        try:
            if sync_mode:
                await self._queue.put(item)
            else:
                # В async-режиме не блокируемся, при переполнении просто логируем и отбрасываем
                self._queue.put_nowait(item)
            self._stats["enqueued_total"] += 1
        except asyncio.QueueFull:
            self._stats["dropped_total"] += 1
            self._log_drop()
            if future and not future.done():
                future.set_exception(RuntimeError("HistoryWriteBuffer queue is full"))
            return

        if sync_mode and future is not None:
            await future

    def _log_drop(self) -> None:
        """
        Отбрасывание логируется с ограничением частоты: при переполнении поток
        сообщений идёт со скоростью записи и сам по себе становится проблемой
        (в одном инциденте — 618 МБ логов). Точный счёт остаётся в dropped_total.
        """
        self._drops_since_last_log += 1
        now = time.monotonic()
        last = self._drop_log_last_monotonic

        if (
            last is not None
            and self._drop_log_interval_sec > 0
            and (now - last) < self._drop_log_interval_sec
        ):
            return

        dropped_in_window = self._drops_since_last_log
        self._drops_since_last_log = 0
        self._drop_log_last_monotonic = now

        if last is None:
            self._logger.error(
                "HistoryWriteBuffer '%s' queue is full (queue_max_size=%s), dropping items in async mode; "
                "далее не чаще раза в %.0f с",
                self._name,
                self._queue.maxsize,
                self._drop_log_interval_sec,
            )
        else:
            self._logger.error(
                "HistoryWriteBuffer '%s' queue is full: отброшено %d элементов за %.0f с "
                "(dropped_total=%s, worker_alive=%s, seconds_since_last_flush=%.1f)",
                self._name,
                dropped_in_window,
                now - last,
                self._stats["dropped_total"],
                self.is_worker_alive(),
                self._seconds_since(self._last_flush_monotonic),
            )

    async def _spool_worker(self) -> None:
        spool = self._spool
        delay = 1.0
        while not self._stopped or spool.size:
            await spool.ready.wait()
            try:
                rows = await spool.peek(self._max_batch_size)
                if not rows:
                    continue
                if await self._flush_pending([payload for _, payload in rows]):
                    await spool.acknowledge(rows)
                    delay = 1.0
                    continue
            except Exception:
                self._stats["spool_errors_total"] += 1
                self._logger.exception("Cannot read or acknowledge local history spool %s", self._name)
            if self._stopped:
                return
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30.0)

    async def _worker(self) -> None:
        """
        Основной цикл фонового воркера.
        Собирает пачки из очереди и передает их в flush_func.
        """
        if self._spool is not None:
            await self._spool_worker()
            return
        pending: List[Any] = []

        try:
            while not self._stopped or not self._queue.empty():
                try:
                    if not pending:
                        try:
                            item = await asyncio.wait_for(self._queue.get(), timeout=self._max_batch_interval_sec)
                        except asyncio.TimeoutError:
                            continue
                        pending.append(item)

                    # Добираем пачку до max_batch_size без ожидания
                    while len(pending) < self._max_batch_size:
                        try:
                            pending.append(self._queue.get_nowait())
                        except asyncio.QueueEmpty:
                            break

                    await self._flush_pending(pending)
                    pending.clear()

                except asyncio.CancelledError:
                    # Отмена незакрытого буфера — авария: очередь останется без слива
                    if not self._stopped:
                        self._worker_exit_reason = "cancelled"
                        self._logger.critical(
                            "HistoryWriteBuffer '%s' worker cancelled while running, %d items pending",
                            self._name,
                            len(pending) + self._queue.qsize(),
                        )
                    raise
                except Exception as e:
                    self._logger.error("HistoryWriteBuffer '%s' worker error: %s", self._name, e, exc_info=True)

            # Финальный флаш оставшихся данных
            if pending:
                try:
                    await self._flush_pending(pending)
                except Exception as e:
                    self._logger.error("HistoryWriteBuffer '%s' final flush error: %s", self._name, e, exc_info=True)
        except asyncio.CancelledError:
            raise
        except BaseException as e:
            # Без этого воркер умирал молча: никто не ждёт task, и трассировка теряется
            self._worker_exit_reason = f"{type(e).__name__}: {e}"
            self._logger.critical(
                "HistoryWriteBuffer '%s' worker terminated by %r",
                self._name,
                e,
                exc_info=True,
            )
            raise

    async def _flush_pending(self, batch: List[Any]) -> bool:
        if not batch:
            return True

        started_at = time.perf_counter()
        started_at_marker = time.monotonic()
        self._flush_started_monotonic = started_at_marker
        try:
            if self._flush_timeout_sec > 0:
                async with asyncio.timeout(self._flush_timeout_sec):
                    await self._flush_func(batch)
            else:
                await self._flush_func(batch)
            duration_ms = (time.perf_counter() - started_at) * 1000.0
            batch_size = len(batch)
            self._stats["flush_batches_total"] += 1
            self._stats["flushed_items_total"] += batch_size
            self._stats["last_batch_size"] = batch_size
            self._stats["max_batch_size_seen"] = max(
                int(self._stats["max_batch_size_seen"]),
                batch_size,
            )
            _observe_timing(self._stats["flush_duration"], duration_ms)
            # Отметка успеха: по ней видно «данные не доезжают», даже когда воркер жив
            self._last_flush_monotonic = time.monotonic()
            self._worker_restart_attempt = 0
            # Уведомляем ожидающих о завершении
            now = time.time()
            for item in batch:
                fut: Optional[asyncio.Future] = getattr(item, "future", None)
                if fut is not None and not fut.done():
                    fut.set_result(now)
            return True
        except Exception as e:
            duration_ms = (time.perf_counter() - started_at) * 1000.0
            duration_sec = duration_ms / 1000.0
            batch_size = len(batch)
            timed_out = isinstance(e, (asyncio.TimeoutError, TimeoutError))
            if timed_out:
                self._stats["flush_timeouts_total"] += 1
                # Не подменять текст внутреннего таймаута (query/flush/command)
                # ярлыком внешнего бюджета буфера: иначе в логе «120s» при срабатывании 30 с.
                if not str(e).strip():
                    e = TimeoutError(
                        f"flush timed out after {duration_sec:.1f}s (layer=buffer)"
                    )
            self._stats["flush_errors_total"] += 1
            if self._spool is None:
                self._stats["flush_dropped_items_total"] += batch_size
            self._stats["last_flush_error"] = str(e)
            self._stats["last_batch_size"] = batch_size
            self._stats["max_batch_size_seen"] = max(
                int(self._stats["max_batch_size_seen"]),
                batch_size,
            )
            _observe_timing(self._stats["flush_duration"], duration_ms)
            self._logger.error(
                "HistoryWriteBuffer '%s' flush failed for %d items after %.1fs: %s",
                self._name,
                len(batch),
                duration_sec,
                e,
                exc_info=not timed_out,
            )
            for item in batch:
                fut: Optional[asyncio.Future] = getattr(item, "future", None)
                if fut is not None and not fut.done():
                    fut.set_exception(e)
            return False
        finally:
            if self._flush_started_monotonic == started_at_marker:
                self._flush_started_monotonic = None

try:
    from asyncua.common.events import get_event_properties_from_type_node
except ImportError:
    # Fallback для старых версий asyncua
    async def get_event_properties_from_type_node(event_type):
        """Получение свойств события из типа узла"""
        return []

def validate_table_name(name: str) -> None:
    """
    Валидация имени таблицы для предотвращения SQL инъекций.
    
    Args:
        name: Имя таблицы для проверки
        
    Raises:
        ValueError: Если имя таблицы содержит недопустимые символы
    """
    import re
    if not re.match(r'^[\w\-]+$', name):
        raise ValueError(f"Invalid table name: {name}")


from .opc_node_id import coerce_node_id as _coerce_node_id


class HistoryTimescale(HistoryStorageInterface):
    """
    Backend для хранения исторических данных OPC UA в PostgreSQL с TimescaleDB.
    
    Новая архитектура использует единые таблицы:
    - variables_history: для всех переменных
    - events_history: для всех событий
    - variable_metadata: метаданные переменных
    - event_sources: источники событий (с периодом хранения)
    - event_types: типы событий (с расширенными полями)
    
    Особенности:
    - Единая таблица для всех переменных с полем variable_id
    - Единая таблица для всех событий с полями source_id и event_type_id
    - Настраиваемая схема (по умолчанию 'public')
    - TimescaleDB hypertables для оптимизации временных рядов
    - Дополнительное партиционирование по source_id (TimescaleDB 2+)
    - Период хранения и max_records устанавливается для источника событий
    
    Attributes:
        max_history_data_response_size (int): Потолок числа значений в одном ответе HistoryRead.
            Псевдоним параметра history_read_max_response_rows; в отличие от прежнего
            одноимённого атрибута действительно соблюдается при чтении.
        logger (logging.Logger): Логгер для записи событий
        _datachanges_period (dict): Словарь периодов хранения данных по узлам
        _conn_params (dict): Параметры подключения к базе данных
        _event_fields (dict): Словарь полей событий по источникам
        _pool (asyncpg.Pool): Пул соединений с базой данных
        _min_size (int): Минимальное количество соединений в пуле
        _max_size (int): Максимальное количество соединений в пуле
        _initialized (bool): Флаг инициализации таблиц
        _schema (str): Имя схемы для размещения таблиц истории
        _history_last_values_lookback (Optional[timedelta]): Окно фоллбэка по истории для
            последних значений (параметр history_last_values_lookback; None — вся история)
        _history_last_values_fallback_chunk_size (int): Размер пачки фоллбэка read_last_values
        _history_last_values_fallback_batch_timeout_sec (float): Таймаут одной пачки фоллбэка
        _history_last_values_fallback_budget_sec (float): Общий бюджет времени фоллбэка за вызов

    Инвариант variables_last_value: у каждой зарегистрированной переменной есть строка
    (регистрация и старт её создают, см. seed_last_values), поэтому чтение последних
    значений не обращается к hypertable variables_history.
    """

    def _build_group_key_from_node_id(self, node_id_str: str) -> str:
        """
        Простая эвристика для группировки переменных по «вышестоящему узлу».

        По сути, используем префикс NodeId до последней точки, если она есть.
        Это позволяет группировать переменные, имена которых имеют иерархический формат.
        """
        try:
            if "." in node_id_str:
                return node_id_str.rsplit(".", 1)[0]
            return node_id_str
        except Exception:
            return node_id_str or "default"

    def _format_node_id(self, node_id: ua.NodeId) -> str:
        """
        Формирует стандартное имя узла OPC UA в формате ns=X;t=Y.
        
        Args:
            node_id: OPC UA NodeId или совместимый объект (Node, Variant)
            
        Returns:
            str: Строка в формате "ns=X;t=Y"
        """
        # Приведение к ua.NodeId при необходимости
        try:
            # Случай: asyncua Node
            if hasattr(node_id, 'nodeid'):
                node_id = node_id.nodeid
            # Случай: Variant с Value=NodeId
            if hasattr(node_id, 'Value') and isinstance(node_id.Value, ua.NodeId):
                node_id = node_id.Value
        except Exception:
            pass
        
        # Если после приведения это строка вида ns=..;t=.. — вернуть как есть
        if isinstance(node_id, str) and node_id.startswith('ns=') and ';' in node_id:
            return node_id
        
        # Если это уже ua.NodeId — собрать каноническую строку
        try:
            node_id_type_map = {
                ua.NodeIdType.TwoByte: 'i',
                ua.NodeIdType.FourByte: 'i', 
                ua.NodeIdType.Numeric: 'i',
                ua.NodeIdType.String: 's',
                ua.NodeIdType.Guid: 'g',
                ua.NodeIdType.ByteString: 'b'
            }
            type_key = getattr(node_id, 'NodeIdType', None)
            ns = getattr(node_id, 'NamespaceIndex', None)
            ident = getattr(node_id, 'Identifier', None)
            if type_key is not None and ns is not None and ident is not None:
                tchar = node_id_type_map.get(type_key, 'x')
                return f"ns={ns};{tchar}={ident}"
        except Exception:
            pass
        
        # Фоллбэк: строковое представление
        return str(node_id)

    def _normalize_event_type_name(self, name: str) -> str:
        """
        Нормализует имя типа события: убирает префикс вида 'ns=..;s=' если он присутствует.
        """
        if name.startswith('ns=') and ';s=' in name:
            try:
                return name.split(';s=', 1)[1]
            except Exception:
                return name
        return name

    def _get_node_data_type(self, node_id: ua.NodeId, datavalue: Optional[ua.DataValue] = None) -> str:
        """
        Определяет тип данных переменной на основе DataValue или контекста.
        
        Args:
            node_id: OPC UA NodeId переменной
            datavalue: DataValue переменной (опционально)
            
        Returns:
            str: Строковое представление типа данных переменной
        """
        # Если передан DataValue, определяем тип по нему
        if datavalue and hasattr(datavalue, 'Value') and datavalue.Value is not None:
            variant_type = datavalue.Value.VariantType
            if variant_type:
                # Маппинг типов OPC UA VariantType на читаемые названия
                variant_type_map = {
                    ua.VariantType.Boolean: 'Boolean',
                    ua.VariantType.SByte: 'SByte',
                    ua.VariantType.Byte: 'Byte',
                    ua.VariantType.Int16: 'Int16',
                    ua.VariantType.UInt16: 'UInt16',
                    ua.VariantType.Int32: 'Int32',
                    ua.VariantType.UInt32: 'UInt32',
                    ua.VariantType.Int64: 'Int64',
                    ua.VariantType.UInt64: 'UInt64',
                    ua.VariantType.Float: 'Float',
                    ua.VariantType.Double: 'Double',
                    ua.VariantType.String: 'String',
                    ua.VariantType.DateTime: 'DateTime',
                    ua.VariantType.Guid: 'Guid',
                    ua.VariantType.ByteString: 'ByteString',
                    ua.VariantType.XmlElement: 'XmlElement',
                    ua.VariantType.NodeId: 'NodeId',
                    ua.VariantType.ExpandedNodeId: 'ExpandedNodeId',
                    ua.VariantType.StatusCode: 'StatusCode',
                    ua.VariantType.QualifiedName: 'QualifiedName',
                    ua.VariantType.LocalizedText: 'LocalizedText',
                    ua.VariantType.ExtensionObject: 'ExtensionObject',
                    ua.VariantType.DataValue: 'DataValue',
                    ua.VariantType.Variant: 'Variant',
                    ua.VariantType.DiagnosticInfo: 'DiagnosticInfo',
                }
                return variant_type_map.get(variant_type, str(variant_type))
        
        # Если DataValue не передан, пытаемся определить по контексту NodeId
        # Это может быть полезно для предварительной регистрации переменных
        # Например, если знаем, что переменная с определенным NodeId всегда Double
        
        # Маппинг известных переменных по их NodeId
        known_variables = {
            # Пример: если знаем, что переменная с NodeId i=2 всегда Double
            # Можно расширить этот маппинг на основе специфики приложения
        }
        
        # Формируем ключ для поиска
        node_key = f"ns={node_id.NamespaceIndex};i={node_id.Identifier}"
        
        # Возвращаем известный тип или "Unknown" если не определен
        return known_variables.get(node_key, "Unknown")

    def __init__(
        self, 
        user: str = 'postgres', 
        password: str = 'postmaster', 
        database: str = 'opcua', 
        host: str = 'localhost', 
        port: int = 5432,
        min_size: int = 1,
        max_size: int = 10,
        schema: str = 'public',
        sslmode: Optional[str] = None,
        config_file: Optional[str] = None,
        encrypted_config: Optional[str] = None,
        master_password: Optional[str] = None,
        global_retention_period: Optional[timedelta] = None,
        # Параметры оптимизации записи истории и кэшей
        history_write_batch_enabled: bool = True,
        history_write_max_batch_size: int = 500,
        history_write_max_batch_interval_sec: float = 1.0,
        history_write_queue_max_size: int = 10000,
        history_write_durability_mode: str = "async",
        history_write_read_consistency_mode: str = "local",
        history_cache_enabled: bool = True,
        history_last_values_cache_enabled: bool = True,
        history_last_values_cache_max_size_mb: int = 100,
        history_last_values_init_batch_size: int = 1000,
        history_last_values_lookback: Optional[timedelta] = DEFAULT_LAST_VALUES_LOOKBACK,
        history_last_values_fallback_chunk_size: int = 100,
        history_last_values_fallback_batch_timeout_sec: float = 30.0,
        history_last_values_fallback_budget_sec: float = 60.0,
        history_metadata_cache_enabled: bool = True,
        history_metadata_cache_init_max_rows: int = 500000,
        db_query_timeout_sec: Optional[float] = 30.0,
        db_pool_close_timeout_sec: float = 5.0,
        db_pool_create_timeout_sec: float = 30.0,
        db_lock_wait_timeout_sec: float = 60.0,
        db_command_timeout_sec: Optional[float] = 60.0,
        db_tcp_keepalive_idle_sec: int = 30,
        db_tcp_keepalive_interval_sec: int = 10,
        db_tcp_keepalive_count: int = 3,
        db_tcp_user_timeout_sec: float = 60.0,
        history_flush_timeout_sec: float = DEFAULT_FLUSH_TIMEOUT_SEC,
        history_worker_stall_timeout_sec: float = DEFAULT_WORKER_STALL_TIMEOUT_SEC,
        db_application_name: str = DEFAULT_DB_APPLICATION_NAME,
        ensure_indexes_on_startup: bool = True,
        # Параметры чтения истории
        history_read_max_response_rows: Optional[int] = None,
        history_read_continuation_max_entries: int = 1024,
        history_read_continuation_ttl_sec: float = 300.0,
        history_spool_dir: Optional[str] = None,
        **kwargs
    ) -> None:
        """
        Инициализация HistoryTimescale.
        
        Args:
            user: Имя пользователя базы данных
            password: Пароль пользователя
            database: Имя базы данных
            host: Хост базы данных
            port: Порт базы данных
            min_size: Минимальное количество соединений в пуле
            max_size: Максимальное количество соединений в пуле
            schema: Имя схемы для размещения таблиц истории (по умолчанию 'public')
            sslmode: Режим SSL подключения ('disable', 'require', 'verify-ca', 'verify-full')
            config_file: Путь к файлу зашифрованной конфигурации
            encrypted_config: Зашифрованная конфигурация в виде строки
            master_password: Главный пароль для расшифровки конфигурации
            global_retention_period: Глобальная максимальная глубина хранения (TimescaleDB retention policy) для таблиц *history.
                Если None — глобальная политика не настраивается (поведение как раньше).
            ensure_indexes_on_startup: Строить недостающие индексы на старте. При False индекс
                по непустой таблице не строится (обычный CREATE INDEX блокирует запись), в лог идёт
                WARNING с онлайн-DDL, а сборка выполняется заранее через uapg.maintenance / `uapg indexes`.
            history_last_values_lookback: Окно поиска последнего значения в variables_history
                для read_last_values (фоллбэк) и backfill_last_values, когда вызов не задаёт
                history_lookback сам. По умолчанию 7 суток (DEFAULT_LAST_VALUES_LOOKBACK):
                предикат по времени отсекает чанки hypertable, а без него переменная без
                истории заставляет пройти индексы всех чанков. None — вся история. Явный
                history_lookback вызова (в том числе None) главнее. Нижняя граница — 1 минута.
            history_last_values_fallback_chunk_size: Сколько переменных read_last_values
                отправляет в историю одним запросом при фоллбэке (минимум 1).
            history_last_values_fallback_batch_timeout_sec: Таймаут одной пачки фоллбэка.
                Запрос идёт мимо _run_db_operation, поэтому его таймаут не вызывает
                _force_reconnect и не рвёт пул (минимум 1 с).
            history_last_values_fallback_budget_sec: Общий бюджет времени фоллбэка за один
                вызов read_last_values. По исчерпании отдаётся собранное, остальные узлы
                получают None, в лог идёт один WARNING (минимум 1 с).
            history_read_max_response_rows: Потолок числа значений в одном ответе HistoryRead
                (по умолчанию DEFAULT_READ_MAX_RESPONSE_ROWS). Принимается и под именем
                max_history_data_response_size — так его называет asyncua, и так его передают
                примеры; раньше такой kwarg уходил в asyncpg.create_pool и ломал создание пула.
                Клиентский NumValuesPerNode дальше этого не пускается, остаток отдаётся
                по continuation point. Это тот же смысл, что у max_history_data_response_size
                в asyncua, но в отличие от прежнего одноимённого атрибута параметр
                действительно читается.
            history_read_continuation_max_entries: Сколько выданных continuation points помнить.
                Нужно, потому что asyncua передаёт бэкенду только метку времени — см.
                uapg.read_continuation. При вытеснении чтение деградирует, но не ломается.
            history_read_continuation_ttl_sec: Время жизни записи о выданной метке.
        """
        # max_history_data_response_size — имя из asyncua. Его передают примеры и внешний
        # код, а необъявленный kwarg уходил в _conn_params и дальше в asyncpg.create_pool,
        # где такого параметра нет: пул не создавался вовсе. Принимаем как псевдоним.
        alias_rows = kwargs.pop("max_history_data_response_size", None)
        if history_read_max_response_rows is None:
            history_read_max_response_rows = (
                DEFAULT_READ_MAX_RESPONSE_ROWS if alias_rows is None else alias_rows
            )
        # Публичный атрибут оставлен, чтобы не ломать внешний код, но читается приватное поле.
        self.max_history_data_response_size = max(1, int(history_read_max_response_rows))
        self._history_read_max_response_rows = self.max_history_data_response_size
        self._read_continuations = ReadContinuationStore(
            max_entries=history_read_continuation_max_entries,
            ttl_sec=history_read_continuation_ttl_sec,
        )
        self.logger = logging.getLogger('uapg.history_timescale')
        self._datachanges_period = {}
        self._event_fields = {}
        self._pool = None
        self._min_size = min_size
        self._max_size = max_size
        self._initialized = False
        self._schema = schema
        self._pool_lock = asyncio.Lock()
        self._reconnect_lock = asyncio.Lock()
        self._stop_event = asyncio.Event()
        self._reconnect_task = None
        self._stopping = False
        self._reconnect_min_delay = 1.0
        self._reconnect_max_delay = 30.0
        self._was_healthy = True
        self._db_unavailable_since = None
        self._last_throttled_log_at = None
        self._db_query_timeout_sec = (
            None
            if db_query_timeout_sec is None or float(db_query_timeout_sec) <= 0
            else float(db_query_timeout_sec)
        )
        self._db_pool_close_timeout_sec = max(0.1, float(db_pool_close_timeout_sec))
        # Ограничиваем также ожидание пересоздания пула в _ensure_pool.
        self._db_pool_create_timeout_sec = max(1.0, float(db_pool_create_timeout_sec))
        self._db_lock_wait_timeout_sec = max(1.0, float(db_lock_wait_timeout_sec))
        # command_timeout действует внутри asyncpg и покрывает в том числе BEGIN,
        # COMMIT и ROLLBACK, которые контекст транзакции шлёт без явного timeout.
        self._db_command_timeout_sec = (
            None
            if db_command_timeout_sec is None or float(db_command_timeout_sec) <= 0
            else float(db_command_timeout_sec)
        )
        self._db_tcp_keepalive_idle_sec = max(0, int(db_tcp_keepalive_idle_sec))
        self._db_tcp_keepalive_interval_sec = max(1, int(db_tcp_keepalive_interval_sec))
        self._db_tcp_keepalive_count = max(1, int(db_tcp_keepalive_count))
        self._db_tcp_user_timeout_sec = max(0.0, float(db_tcp_user_timeout_sec))
        self._history_flush_timeout_sec = max(0.0, float(history_flush_timeout_sec))
        self._history_worker_stall_timeout_sec = max(0.0, float(history_worker_stall_timeout_sec))
        self._db_application_name = str(db_application_name or "").strip() or DEFAULT_DB_APPLICATION_NAME
        self._ensure_indexes_on_startup = bool(ensure_indexes_on_startup)
        # Индексы, пропущенные на старте при ensure_indexes_on_startup=False: имя -> онлайн-DDL.
        self._startup_indexes_missing: Dict[str, str] = {}
        # Лишние индексы: старт их только показывает. Удаление индекса необратимо,
        # поэтому решение за оператором — uapg indexes apply --drop-obsolete.
        self._startup_indexes_obsolete: Dict[str, str] = {}
        # Последнее время, когда мы писали агрегированное сообщение о длительной недоступности БД
        self._last_reconnect_outage_log_at = None
        self._failed_value_saves_counter = 0
        self._failed_event_saves_counter = 0

        # Глобальная политика хранения на уровне hypertable (TimescaleDB).
        # Используется как верхняя граница для per-node retention_period.
        self._global_retention_period: Optional[timedelta] = global_retention_period

        # OPC UA nodes для экспонирования текущих настроек хранения истории (только Timescale).
        # Заполняется через expose_history_settings_nodes().
        self._opcua_history_settings_nodes: Dict[str, Any] = {}
        self._opcua_history_settings_namespace_index: Optional[int] = None
        self._opcua_history_settings_parent: Any = None

        # Параметры оптимизации записи истории
        self._history_write_batch_enabled = history_write_batch_enabled
        self._history_write_max_batch_size = int(history_write_max_batch_size)
        self._history_write_max_batch_interval_sec = float(history_write_max_batch_interval_sec)
        self._history_write_queue_max_size = int(history_write_queue_max_size)
        self._history_spool_dir = history_spool_dir
        self._history_write_durability_mode = history_write_durability_mode
        self._history_write_read_consistency_mode = history_write_read_consistency_mode
        self._history_cache_enabled = history_cache_enabled

        # Параметры и структуры кэша последних значений
        self._history_last_values_cache_enabled = history_last_values_cache_enabled
        self._history_last_values_cache_max_size_mb = int(history_last_values_cache_max_size_mb)
        self._history_last_values_init_batch_size = int(history_last_values_init_batch_size)
        self._history_last_values_lookback = (
            None
            if history_last_values_lookback is None
            else max(timedelta(minutes=1), history_last_values_lookback)
        )
        self._history_last_values_fallback_chunk_size = max(1, int(history_last_values_fallback_chunk_size))
        self._history_last_values_fallback_batch_timeout_sec = max(
            1.0, float(history_last_values_fallback_batch_timeout_sec)
        )
        self._history_last_values_fallback_budget_sec = max(
            1.0, float(history_last_values_fallback_budget_sec)
        )
        # variable_id -> DataValue
        self._last_values_cache: Dict[int, ua.DataValue] = {}

        # Кэши метаданных (node_id / event_type -> внутренние идентификаторы)
        # Используются для снижения количества обращений к variable_metadata / event_sources / event_types.
        self._variable_metadata_cache: Dict[str, int] = {}
        self._variable_types: Dict[int, str] = {}
        # Упорядочиваем смену типа одной переменной и ограничиваем число
        # одновременных проверок при первом кадре после старта.
        self._type_locks = [asyncio.Lock() for _ in range(min(8, int(max_size)))]
        self._event_source_cache: Dict[str, int] = {}
        self._event_type_cache: Dict[str, int] = {}

        # Параметры кэша метаданных
        self._history_metadata_cache_enabled = history_metadata_cache_enabled
        self._history_metadata_cache_init_max_rows = int(history_metadata_cache_init_max_rows)

        # Статистика эффективности кэшей (минимальный накладной расход — простые счётчики)
        # Значения увеличиваются только монотонно; сброс возможен через публичный метод.
        self._cache_stats: Dict[str, int] = {
            # In-memory кэш последних значений (variable_id -> DataValue)
            "last_values_memory_hits": 0,
            "last_values_memory_misses": 0,
            # Таблица variables_last_value как кэш в БД
            "last_values_table_hits": 0,
            "last_values_table_misses": 0,
            # Fallback к основной таблице истории (variables_history)
            "last_values_history_fallbacks": 0,
            "last_values_history_fallbacks_skipped": 0,
            # Пачки фоллбэка, остановленные таймаутом, и узлы, до которых он не дошёл
            "last_values_fallback_timeouts": 0,
            "last_values_fallback_unprocessed": 0,
            # Строки-сиды, созданные регистрацией, ремонтом на старте и фоллбэком
            "last_values_seeded": 0,
            # Кэш метаданных переменных (node_id -> variable_id)
            "variable_metadata_hits": 0,
            "variable_metadata_misses": 0,
            # Кэш источников событий (source_node_id -> source_id)
            "event_source_hits": 0,
            "event_source_misses": 0,
            # Кэш типов событий (event_type_name -> event_type_id)
            "event_type_hits": 0,
            "event_type_misses": 0,
        }

        # Метрики производительности записи/БД. Чтение не обращается к БД.
        self._performance_counters: Dict[str, int] = self._new_performance_counters()
        self._performance_timings: Dict[str, Dict[str, float]] = self._new_performance_timings()

        # Подавление первого уведомления datachange после подписки
        self.suppress_initial_datachange = True
        self._pending_initial_datachange_skip: Dict[str, bool] = {}

        # Буферы для батчевой записи истории
        self._value_write_buffer: Optional[HistoryWriteBuffer] = None
        self._event_write_buffer: Optional[HistoryWriteBuffer] = None

        # OPC UA nodes для экспонирования текущих метрик производительности.
        self._opcua_history_metrics_nodes: Dict[str, Any] = {}
        self._opcua_history_metrics_namespace_index: Optional[int] = None
        self._opcua_history_metrics_parent: Any = None

        # Инициализация параметров подключения
        self._conn_params = self._init_connection_params(
            user, password, database, host, port,
            sslmode, config_file, encrypted_config, master_password, **kwargs
        )
    
    def _init_connection_params(
        self,
        user: str,
        password: str,
        database: str,
        host: str,
        port: int,
        sslmode: Optional[str] = None,
        config_file: Optional[str] = None,
        encrypted_config: Optional[str] = None,
        master_password: Optional[str] = None,
        **kwargs
    ) -> dict:
        """
        Инициализация параметров подключения с поддержкой зашифрованной конфигурации.
        
        Args:
            user: Имя пользователя базы данных
            password: Пароль пользователя
            database: Имя базы данных
            host: Хост базы данных
            port: Порт базы данных
            sslmode: Режим SSL подключения ('disable', 'require', 'verify-ca', 'verify-full')
            config_file: Путь к файлу зашифрованной конфигурации
            encrypted_config: Зашифрованная конфигурация в виде строки
            master_password: Главный пароль для расшифровки конфигурации
            
        Returns:
            Словарь с параметрами подключения
        """
        # Приоритет: зашифрованная конфигурация > файл конфигурации > прямые параметры
        if encrypted_config and master_password:
            try:
                # Создаем временный DatabaseManager для расшифровки
                temp_manager = DatabaseManager(master_password)
                # Расшифровываем конфигурацию из строки
                decrypted_config = temp_manager._decrypt_config(encrypted_config.encode())
                self.logger.info("Using encrypted configuration from string")
                config_params = {
                    'user': decrypted_config.get('user', user),
                    'password': decrypted_config.get('password', password),
                    'database': decrypted_config.get('database', database),
                    'host': decrypted_config.get('host', host),
                    'port': decrypted_config.get('port', port),
                    'schema': decrypted_config.get('schema', self._schema),
                    'sslmode': decrypted_config.get('sslmode', sslmode)
                }
                # Обновляем схему если она указана в конфигурации
                if 'schema' in decrypted_config:
                    self._schema = decrypted_config['schema']
                # Добавляем дополнительные параметры из kwargs
                config_params.update(kwargs)
                return config_params
            except Exception as e:
                self.logger.warning(f"Failed to decrypt configuration string: {e}, using direct parameters")
        
        elif config_file and master_password:
            try:
                # Создаем DatabaseManager для загрузки конфигурации из файла
                temp_manager = DatabaseManager(master_password, config_file)
                if temp_manager.config:
                    self.logger.info(f"Using configuration from file: {config_file}")
                    config_params = {
                        'user': temp_manager.config.get('user', user),
                        'password': temp_manager.config.get('password', password),
                        'database': temp_manager.config.get('database', database),
                        'host': temp_manager.config.get('host', host),
                        'port': temp_manager.config.get('port', port),
                        'schema': temp_manager.config.get('schema', self._schema),
                        'sslmode': temp_manager.config.get('sslmode', sslmode)
                    }
                    # Обновляем схему если она указана в конфигурации
                    if 'schema' in temp_manager.config:
                        self._schema = temp_manager.config['schema']
                    # Добавляем дополнительные параметры из kwargs
                    config_params.update(kwargs)
                    return config_params
                else:
                    self.logger.warning(f"Configuration file {config_file} is empty or invalid, using direct parameters")
            except Exception as e:
                self.logger.warning(f"Failed to load configuration from file {config_file}: {e}, using direct parameters")
        
        # Используем прямые параметры как fallback
        self.logger.info("Using direct connection parameters")
        base_params = {
            'user': user,
            'password': password,
            'database': database,
            'host': host,
            'port': port,
            'schema': self._schema
        }
        # Добавляем sslmode если он указан
        if sslmode is not None:
            base_params['sslmode'] = sslmode
        # Добавляем дополнительные параметры из kwargs
        base_params.update(kwargs)
        return base_params

    def get_connection_info(self) -> dict:
        """
        Получение информации о текущих параметрах подключения.
        
        Returns:
            Словарь с информацией о подключении
        """
        return {
            'user': self._conn_params['user'],
            'host': self._conn_params['host'],
            'port': self._conn_params['port'],
            'database': self._conn_params['database'],
            'schema': self._schema,
            'min_size': self._min_size,
            'max_size': self._max_size,
            'initialized': self._initialized
        }

    def get_cache_stats(self) -> dict:
        """
        Получение текущей статистики эффективности кэшей модуля истории.

        Возвращаются только числовые счётчики, инкрементируемые при обращениях к кэшу.
        Метод не выполняет обращений к БД и имеет минимальный накладной расход.
        """
        # Возвращаем копию, чтобы внешний код не мог повлиять на внутренние счётчики.
        return dict(self._cache_stats)

    def reset_cache_stats(self) -> None:
        """
        Сброс статистики эффективности кэшей.

        Полезно при длительной работе сервера или перед началом измерений.
        """
        for key in self._cache_stats:
            self._cache_stats[key] = 0

    @staticmethod
    def _new_performance_counters() -> Dict[str, int]:
        return {
            "save_node_value_calls_total": 0,
            "save_node_value_errors_total": 0,
            "save_event_calls_total": 0,
            "save_event_errors_total": 0,
            "db_operation_timeouts_total": 0,
            "db_reconnects_total": 0,
            "db_reconnect_skipped_total": 0,
            "db_pool_wait_timeouts_total": 0,
            # Считается только в HistoryTimescaleV2 (проба готовности бэкфила).
            "events_backfill_probe_failures_total": 0,
            "events_trgm_index_failures_total": 0,
        }

    @staticmethod
    def _new_performance_timings() -> Dict[str, Dict[str, float]]:
        return {
            "variable_flush_total": _empty_timing_stats(),
            "variable_insert_history": _empty_timing_stats(),
            "variable_upsert_last_value": _empty_timing_stats(),
            "event_flush_total": _empty_timing_stats(),
            "event_insert_history": _empty_timing_stats(),
        }

    def _perf_inc(self, key: str, amount: int = 1) -> None:
        self._performance_counters[key] = self._performance_counters.get(key, 0) + amount

    def _perf_observe_ms(self, key: str, duration_ms: float) -> None:
        stats = self._performance_timings.setdefault(key, _empty_timing_stats())
        _observe_timing(stats, duration_ms)

    @staticmethod
    def _format_timing_metrics(prefix: str, stats: Dict[str, float]) -> Dict[str, float]:
        return {
            f"{prefix}_count": int(stats.get("count", 0)),
            f"{prefix}_total_ms": float(stats.get("total_ms", 0.0)),
            f"{prefix}_last_ms": float(stats.get("last_ms", 0.0)),
            f"{prefix}_max_ms": float(stats.get("max_ms", 0.0)),
            f"{prefix}_avg_ms": float(stats.get("avg_ms", 0.0)),
        }

    def get_performance_metrics(self) -> dict:
        """
        Возвращает снимок метрик производительности без обращений к БД.
        """
        variable_buffer = (
            self._value_write_buffer.get_stats()
            if self._value_write_buffer is not None
            else self._empty_buffer_metrics()
        )
        event_buffer = (
            self._event_write_buffer.get_stats()
            if self._event_write_buffer is not None
            else self._empty_buffer_metrics()
        )

        variable_metrics: Dict[str, Any] = {
            "save_node_value_calls_total": self._performance_counters["save_node_value_calls_total"],
            "save_node_value_errors_total": self._performance_counters["save_node_value_errors_total"],
            **variable_buffer,
            **self._format_timing_metrics("flush", self._performance_timings["variable_flush_total"]),
            **self._format_timing_metrics("insert_history", self._performance_timings["variable_insert_history"]),
            **self._format_timing_metrics("upsert_last_value", self._performance_timings["variable_upsert_last_value"]),
        }
        event_metrics: Dict[str, Any] = {
            "save_event_calls_total": self._performance_counters["save_event_calls_total"],
            "save_event_errors_total": self._performance_counters["save_event_errors_total"],
            **event_buffer,
            **self._format_timing_metrics("flush", self._performance_timings["event_flush_total"]),
            **self._format_timing_metrics("insert_history", self._performance_timings["event_insert_history"]),
        }

        return {
            "write": {
                "variables": variable_metrics,
                "events": event_metrics,
            },
            "db": {
                "timeouts_total": self._performance_counters["db_operation_timeouts_total"],
                "reconnects_total": self._performance_counters["db_reconnects_total"],
                "reconnects_skipped_total": self._performance_counters["db_reconnect_skipped_total"],
                "pool_wait_timeouts_total": self._performance_counters["db_pool_wait_timeouts_total"],
            },
            # Диагностика пути последних значений: рост fallbacks/fallback_timeouts означает,
            # что инвариант «у переменной есть строка в variables_last_value» нарушен.
            "last_values": {
                "memory_hits": self._cache_stats["last_values_memory_hits"],
                "memory_misses": self._cache_stats["last_values_memory_misses"],
                "table_hits": self._cache_stats["last_values_table_hits"],
                "history_fallbacks": self._cache_stats["last_values_history_fallbacks"],
                "history_fallbacks_skipped": self._cache_stats["last_values_history_fallbacks_skipped"],
                "fallback_timeouts": self._cache_stats["last_values_fallback_timeouts"],
                "fallback_unprocessed": self._cache_stats["last_values_fallback_unprocessed"],
                "seeded": self._cache_stats["last_values_seeded"],
            },
            "retention": {
                "per_variable_cleanup_enabled": False,
                "per_event_cleanup_enabled": False,
            },
            "indexes": {
                "ensure_on_startup": bool(self._ensure_indexes_on_startup),
                # > 0: индекс не построен на старте и ждёт онлайн-сборки (uapg indexes apply).
                "startup_missing": len(self._startup_indexes_missing),
                "startup_obsolete": len(self._startup_indexes_obsolete),
            },
            # Промахи говорят, что продолжения приходят без известного нам состояния:
            # направление DESC-чтения тогда восстановить нельзя. Первый запрос каждого
            # чтения промахивается законно, поэтому смотреть надо на соотношение.
            "read_continuations": self._read_continuations.get_stats(),
            "config": {
                "history_read_max_response_rows": int(self._history_read_max_response_rows),
                "history_write_batch_enabled": bool(self._history_write_batch_enabled),
                "history_write_max_batch_size": int(self._history_write_max_batch_size),
                "history_write_max_batch_interval_sec": float(self._history_write_max_batch_interval_sec),
                "history_write_queue_max_size": int(self._history_write_queue_max_size),
                "history_write_durability_mode": str(self._history_write_durability_mode),
                "history_write_read_consistency_mode": str(self._history_write_read_consistency_mode),
                "db_query_timeout_sec": self._db_query_timeout_sec,
                "history_last_values_lookback_sec": (
                    None
                    if self._history_last_values_lookback is None
                    else self._history_last_values_lookback.total_seconds()
                ),
                "history_last_values_fallback_chunk_size": self._history_last_values_fallback_chunk_size,
                "history_last_values_fallback_batch_timeout_sec": self._history_last_values_fallback_batch_timeout_sec,
                "history_last_values_fallback_budget_sec": self._history_last_values_fallback_budget_sec,
                "db_pool_create_timeout_sec": float(self._db_pool_create_timeout_sec),
                "db_lock_wait_timeout_sec": float(self._db_lock_wait_timeout_sec),
                "db_command_timeout_sec": self._db_command_timeout_sec,
                "db_tcp_keepalive_idle_sec": int(self._db_tcp_keepalive_idle_sec),
                "db_tcp_user_timeout_sec": float(self._db_tcp_user_timeout_sec),
                "history_flush_timeout_sec": float(self._history_flush_timeout_sec),
                "history_worker_stall_timeout_sec": float(self._history_worker_stall_timeout_sec),
                "db_application_name": str(self._db_application_name),
            },
        }

    @staticmethod
    def _empty_buffer_metrics() -> Dict[str, Any]:
        return {
            "queue_size": 0,
            "spool_enabled": False,
            "spool_errors_total": 0,
            "queue_max_size": 0,
            "queue_fill_ratio": 0.0,
            "enqueue_attempts_total": 0,
            "enqueued_total": 0,
            "dropped_total": 0,
            "flushed_items_total": 0,
            "flush_batches_total": 0,
            "last_batch_size": 0,
            "max_batch_size_seen": 0,
            "flush_errors_total": 0,
            "flush_timeouts_total": 0,
            "flush_dropped_items_total": 0,
            "last_flush_error": "",
            "last_flush_duration_ms": 0.0,
            "max_flush_duration_ms": 0.0,
            "avg_flush_duration_ms": 0.0,
            "total_flush_duration_ms": 0.0,
            # Набор ключей обязан совпадать с get_stats(): по нему создаются узлы OPC UA
            "worker_alive": False,
            "worker_restarts_total": 0,
            "worker_stall_restarts_total": 0,
            "last_worker_exit_reason": "",
            "seconds_since_last_flush": -1.0,
            "seconds_since_last_enqueue": -1.0,
            "seconds_in_current_flush": -1.0,
        }

    def reset_performance_metrics(self) -> None:
        """
        Сбрасывает метрики производительности и статистику буферов записи.
        """
        self._performance_counters = self._new_performance_counters()
        self._performance_timings = self._new_performance_timings()
        if self._value_write_buffer is not None:
            self._value_write_buffer.reset_stats()
        if self._event_write_buffer is not None:
            self._event_write_buffer.reset_stats()

    @classmethod
    def from_config_file(
        cls,
        config_file: str,
        master_password: str,
        min_size: int = 1,
        max_size: int = 10
    ) -> 'HistoryTimescale':
        """
        Создание экземпляра из файла зашифрованной конфигурации.
        
        Args:
            config_file: Путь к файлу зашифрованной конфигурации
            master_password: Главный пароль для расшифровки
            min_size: Минимальное количество соединений в пуле
            max_size: Максимальное количество соединений в пуле
            
        Returns:
            Экземпляр HistoryTimescale с загруженной конфигурацией
        """
        return cls(
            config_file=config_file,
            master_password=master_password,
            min_size=min_size,
            max_size=max_size
        )
    
    @classmethod
    def from_encrypted_config(
        cls,
        encrypted_config: str,
        master_password: str,
        min_size: int = 1,
        max_size: int = 10
    ) -> 'HistoryTimescale':
        """
        Создание экземпляра из зашифрованной конфигурации в виде строки.
        
        Args:
            encrypted_config: Зашифрованная конфигурация в виде строки
            master_password: Главный пароль для расшифровки
            min_size: Минимальное количество соединений в пуле
            max_size: Максимальное количество соединений в пуле
            
        Returns:
            Экземпляр HistoryTimescale с расшифрованной конфигурацией
        """
        return cls(
            encrypted_config=encrypted_config,
            master_password=master_password,
            min_size=min_size,
            max_size=max_size
        )

    def update_config(
        self,
        config_file: Optional[str] = None,
        encrypted_config: Optional[str] = None,
        master_password: Optional[str] = None
    ) -> bool:
        """
        Обновление конфигурации подключения.
        
        Args:
            config_file: Путь к файлу зашифрованной конфигурации
            encrypted_config: Зашифрованная конфигурация в виде строки
            master_password: Главный пароль для расшифровки конфигурации
            
        Returns:
            True если конфигурация обновлена успешно
        """
        if self._pool:
            self.logger.warning("Cannot update config while pool is active. Call stop() first.")
            return False
        
        try:
            # Сбрасываем флаг инициализации
            self._initialized = False
            
            # Обновляем параметры подключения
            self._conn_params = self._init_connection_params(
                self._conn_params.get('user', 'postgres'),
                self._conn_params.get('password', 'postmaster'),
                self._conn_params.get('database', 'opcua'),
                self._conn_params.get('host', 'localhost'),
                self._conn_params.get('port', 5432),
                config_file, encrypted_config, master_password
            )
            
            self.logger.info("Configuration updated successfully")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to update configuration: {e}")
            return False

    async def _init_event_storage(self) -> None:
        """В V2 сначала готовим таблицы и реестр типов для повтора событий."""

    async def _start_write_buffers(self) -> None:
        if not (self._history_write_batch_enabled or self._history_spool_dir):
            return
        if self._value_write_buffer is not None:
            return

        queues = []
        try:
            for name, flush, replay in (
                ("variables", self._flush_variable_batch, self._replay_variables),
                ("events", self._flush_event_batch, self._replay_events),
            ):
                spool = None
                if self._history_spool_dir:
                    # Разные БД на одном томе не должны читать журналы друг друга.
                    target = [self._conn_params[k] for k in ("host", "port", "database")] + [self._schema]
                    key = hashlib.sha256(json.dumps(target).encode()).hexdigest()[:24]
                    spool = HistorySpool(
                        Path(self._history_spool_dir) / key / f"{name}.sqlite3",
                        self._history_write_queue_max_size,
                    )
                queue = HistoryWriteBuffer(
                    name=name, logger=self.logger,
                    max_batch_size=self._history_write_max_batch_size if self._history_write_batch_enabled else 1,
                    max_batch_interval_sec=self._history_write_max_batch_interval_sec,
                    queue_max_size=self._history_write_queue_max_size,
                    durability_mode=self._history_write_durability_mode,
                    flush_func=replay if spool else flush,
                    flush_timeout_sec=self._buffer_flush_timeout_sec(),
                    stall_timeout_sec=self._history_worker_stall_timeout_sec,
                    spool=spool,
                )
                queues.append(queue)
                if spool:
                    await spool.open()
                    self.logger.info("Opened %s history spool, pending=%d", name, spool.size)
        except BaseException:
            for queue in queues:
                await queue.stop()
            raise
        self._value_write_buffer, self._event_write_buffer = queues
        for queue in queues:
            queue.start()

    async def init(self) -> None:
        """Инициализация подключения к базе данных и создание таблиц метаданных."""
        try:
            self._stopping = False
            await self._ensure_pool()

            if not self._initialized:
                await self._create_metadata_tables()
                self._initialized = True

            # Инициализируем кэш метаданных переменных после готовности схемы/таблиц
            if self._history_metadata_cache_enabled:
                await self._init_metadata_cache()

            if self._history_last_values_cache_enabled:
                await self._init_last_values_cache()

            # Отложенные события должны попасть в тот же формат, что и новые.
            await self._init_event_storage()
            await self._start_write_buffers()

            if self._reconnect_task is None or self._reconnect_task.done():
                self._stop_event.clear()
                self._reconnect_task = asyncio.create_task(self._reconnect_monitor())
                self.logger.info("Reconnect monitor started")

            # Если OPC UA узлы настроек уже экспонированы — обновим их значениями
            await self.refresh_history_settings_nodes()

            self.logger.info("HistoryTimescale initialized successfully")
        except Exception as e:
            self.logger.error(f"Failed to initialize HistoryTimescale: {e}")
            raise

    async def expose_history_settings_nodes(
        self,
        server: Any,
        namespace_index: int,
        *,
        parent: Any = None,
    ) -> None:
        """
        Экспортирует read-only переменные с настройками хранения истории в адресное пространство OPC UA.

        Размещение по умолчанию: под `0:Server` (внутри `0:Objects`).

        Args:
            server: экземпляр asyncua.Server
            namespace_index: индекс namespace, в котором создавать пользовательские узлы
            parent: опционально, явный родительский узел. Если не задан — используется `0:Server`.
        """
        if server is None:
            raise ValueError("server is required")

        idx = int(namespace_index)

        async def _get_server_parent() -> Any:
            if parent is not None:
                return parent
            # Пытаемся использовать server.nodes.server, если доступно
            try:
                srv_node = getattr(getattr(server, "nodes", None), "server", None)
                if srv_node is not None:
                    return srv_node
            except Exception:
                pass
            # Fallback: ищем 0:Server под 0:Objects
            return await server.nodes.objects.get_child(["0:Server"])

        async def _get_or_add_object(parent_node: Any, name: str) -> Any:
            qn = f"{idx}:{name}"
            try:
                return await parent_node.get_child([qn])
            except Exception:
                return await parent_node.add_object(idx, name)

        async def _get_or_add_variable(parent_node: Any, name: str, initial_value: ua.Variant) -> Any:
            qn = f"{idx}:{name}"
            try:
                return await parent_node.get_child([qn])
            except Exception:
                # В asyncua переменные по умолчанию read-only, поэтому set_writable() не вызываем
                return await parent_node.add_variable(idx, name, initial_value)

        server_parent = await _get_server_parent()
        history_obj = await _get_or_add_object(server_parent, "History")
        settings_obj = await _get_or_add_object(history_obj, "HistorySettings")

        nodes: Dict[str, Any] = {}
        nodes["UapgVersion"] = await _get_or_add_variable(
            settings_obj, "UapgVersion", ua.Variant("unknown", ua.VariantType.String)
        )
        nodes["StorageType"] = await _get_or_add_variable(
            settings_obj, "StorageType", ua.Variant("timescale", ua.VariantType.String)
        )
        nodes["Schema"] = await _get_or_add_variable(
            settings_obj, "Schema", ua.Variant(str(self._schema), ua.VariantType.String)
        )
        nodes["GlobalRetentionSeconds"] = await _get_or_add_variable(
            settings_obj, "GlobalRetentionSeconds", ua.Variant(-1, ua.VariantType.Int64)
        )
        nodes["WriteBatchEnabled"] = await _get_or_add_variable(
            settings_obj, "WriteBatchEnabled", ua.Variant(bool(self._history_write_batch_enabled), ua.VariantType.Boolean)
        )
        nodes["WriteMaxBatchSize"] = await _get_or_add_variable(
            settings_obj, "WriteMaxBatchSize", ua.Variant(int(self._history_write_max_batch_size), ua.VariantType.Int32)
        )
        nodes["WriteMaxBatchIntervalSec"] = await _get_or_add_variable(
            settings_obj, "WriteMaxBatchIntervalSec", ua.Variant(float(self._history_write_max_batch_interval_sec), ua.VariantType.Double)
        )
        nodes["WriteQueueMaxSize"] = await _get_or_add_variable(
            settings_obj, "WriteQueueMaxSize", ua.Variant(int(self._history_write_queue_max_size), ua.VariantType.Int32)
        )
        nodes["WriteDurabilityMode"] = await _get_or_add_variable(
            settings_obj, "WriteDurabilityMode", ua.Variant(str(self._history_write_durability_mode), ua.VariantType.String)
        )
        nodes["WriteReadConsistencyMode"] = await _get_or_add_variable(
            settings_obj, "WriteReadConsistencyMode", ua.Variant(str(self._history_write_read_consistency_mode), ua.VariantType.String)
        )
        nodes["TimescaleExtensionAvailable"] = await _get_or_add_variable(
            settings_obj, "TimescaleExtensionAvailable", ua.Variant(False, ua.VariantType.Boolean)
        )

        self._opcua_history_settings_nodes = nodes
        self._opcua_history_settings_namespace_index = idx
        self._opcua_history_settings_parent = server_parent

        await self.refresh_history_settings_nodes()

    async def refresh_history_settings_nodes(self) -> None:
        """
        Обновляет значения OPC UA переменных (если они были экспонированы).

        No-op если expose_history_settings_nodes() ещё не вызывался.
        """
        if not self._opcua_history_settings_nodes:
            return

        try:
            try:
                uapg_version = importlib_metadata.version("uapg")
            except Exception:
                uapg_version = "unknown"

            retention = self._global_retention_period
            retention_sec = int(retention.total_seconds()) if retention is not None else -1

            ext_available = await self._timescaledb_available()

            values: Dict[str, ua.Variant] = {
                "UapgVersion": ua.Variant(str(uapg_version), ua.VariantType.String),
                "StorageType": ua.Variant("timescale", ua.VariantType.String),
                "Schema": ua.Variant(str(self._schema), ua.VariantType.String),
                "GlobalRetentionSeconds": ua.Variant(retention_sec, ua.VariantType.Int64),
                "WriteBatchEnabled": ua.Variant(bool(self._history_write_batch_enabled), ua.VariantType.Boolean),
                "WriteMaxBatchSize": ua.Variant(int(self._history_write_max_batch_size), ua.VariantType.Int32),
                "WriteMaxBatchIntervalSec": ua.Variant(float(self._history_write_max_batch_interval_sec), ua.VariantType.Double),
                "WriteQueueMaxSize": ua.Variant(int(self._history_write_queue_max_size), ua.VariantType.Int32),
                "WriteDurabilityMode": ua.Variant(str(self._history_write_durability_mode), ua.VariantType.String),
                "WriteReadConsistencyMode": ua.Variant(str(self._history_write_read_consistency_mode), ua.VariantType.String),
                "TimescaleExtensionAvailable": ua.Variant(bool(ext_available), ua.VariantType.Boolean),
            }

            for k, v in values.items():
                node = self._opcua_history_settings_nodes.get(k)
                if node is None:
                    continue
                try:
                    await node.write_value(v)
                except Exception:
                    # Если узел удалён/недоступен — просто пропускаем обновление
                    continue
        except Exception:
            # Никогда не ломаем основную функциональность истории из-за OPC UA витрины настроек
            return

    @staticmethod
    def _metric_node_name(metric_path: str) -> str:
        parts: List[str] = []
        for path_part in metric_path.split("."):
            for word in path_part.split("_"):
                if word:
                    parts.append(word[:1].upper() + word[1:])
        return "".join(parts)

    @staticmethod
    def _flatten_metrics(metrics: Dict[str, Any], prefix: str = "") -> Dict[str, Any]:
        flattened: Dict[str, Any] = {}
        for key, value in metrics.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            if isinstance(value, dict):
                flattened.update(HistoryTimescale._flatten_metrics(value, path))
            else:
                flattened[path] = value
        return flattened

    @staticmethod
    def _metric_variant(value: Any) -> ua.Variant:
        if isinstance(value, bool):
            return ua.Variant(value, ua.VariantType.Boolean)
        if isinstance(value, int):
            return ua.Variant(value, ua.VariantType.Int64)
        if isinstance(value, float):
            return ua.Variant(value, ua.VariantType.Double)
        if value is None:
            return ua.Variant("", ua.VariantType.String)
        return ua.Variant(str(value), ua.VariantType.String)

    async def expose_history_metrics_nodes(
        self,
        server: Any,
        namespace_index: int,
        *,
        parent: Any = None,
    ) -> None:
        """
        Экспортирует read-only переменные с метриками производительности в OPC UA.

        Метрики размещаются в `History/HistoryMetrics` и обновляются только
        явным вызовом `refresh_history_metrics_nodes()`.
        """
        if server is None:
            raise ValueError("server is required")

        idx = int(namespace_index)

        async def _get_server_parent() -> Any:
            if parent is not None:
                return parent
            try:
                srv_node = getattr(getattr(server, "nodes", None), "server", None)
                if srv_node is not None:
                    return srv_node
            except Exception:
                pass
            return await server.nodes.objects.get_child(["0:Server"])

        async def _get_or_add_object(parent_node: Any, name: str) -> Any:
            qn = f"{idx}:{name}"
            try:
                return await parent_node.get_child([qn])
            except Exception:
                return await parent_node.add_object(idx, name)

        async def _get_or_add_variable(parent_node: Any, name: str, initial_value: ua.Variant) -> Any:
            qn = f"{idx}:{name}"
            try:
                return await parent_node.get_child([qn])
            except Exception:
                return await parent_node.add_variable(idx, name, initial_value)

        server_parent = await _get_server_parent()
        history_obj = await _get_or_add_object(server_parent, "History")
        metrics_obj = await _get_or_add_object(history_obj, "HistoryMetrics")

        nodes: Dict[str, Any] = {}
        for metric_path, value in self._flatten_metrics(self.get_performance_metrics()).items():
            node_name = self._metric_node_name(metric_path)
            nodes[metric_path] = await _get_or_add_variable(
                metrics_obj,
                node_name,
                self._metric_variant(value),
            )

        self._opcua_history_metrics_nodes = nodes
        self._opcua_history_metrics_namespace_index = idx
        self._opcua_history_metrics_parent = server_parent

        await self.refresh_history_metrics_nodes()

    async def refresh_history_metrics_nodes(self) -> None:
        """
        Обновляет OPC UA переменные метрик, если они были экспонированы.
        """
        if not self._opcua_history_metrics_nodes:
            return

        try:
            flattened = self._flatten_metrics(self.get_performance_metrics())
            for metric_path, value in flattened.items():
                node = self._opcua_history_metrics_nodes.get(metric_path)
                if node is None:
                    continue
                try:
                    await node.write_value(self._metric_variant(value))
                except Exception:
                    continue
        except Exception:
            return

    def _build_pool_params(self) -> dict:
        pool_params = {
            'user': self._conn_params['user'],
            'password': self._conn_params['password'],
            'database': self._conn_params['database'],
            'host': self._conn_params['host'],
            'port': self._conn_params['port'],
            'min_size': self._min_size,
            'max_size': self._max_size,
            # Ограничение установки каждого соединения; общий бюджет create_pool
            # задаётся отдельно в _create_pool_with_timeout
            'timeout': self._db_pool_create_timeout_sec,
            'command_timeout': self._effective_command_timeout_sec(),
            'init': self._configure_connection,
            'max_inactive_connection_lifetime': 60.0,
        }

        exclude_params = {'user', 'password', 'database', 'host', 'port', 'min_size', 'max_size', 'sslmode', 'schema'}
        for key, value in self._conn_params.items():
            if key not in exclude_params:
                pool_params[key] = value

        if self._conn_params.get('sslmode') == 'disable':
            pool_params['ssl'] = False
        elif self._conn_params.get('sslmode') in ('require', 'verify-ca', 'verify-full'):
            pool_params['ssl'] = True

        server_settings = dict(pool_params.get('server_settings') or {})
        if self._db_application_name:
            server_settings['application_name'] = self._db_application_name
        # При потере маршрута клиентский close() может не дойти до PostgreSQL.
        # Параметры старта сессии сохраняются и после RESET ALL при release().
        if self._db_tcp_keepalive_idle_sec > 0:
            server_settings.setdefault("tcp_keepalives_idle", str(self._db_tcp_keepalive_idle_sec))
            server_settings.setdefault("tcp_keepalives_interval", str(self._db_tcp_keepalive_interval_sec))
            server_settings.setdefault("tcp_keepalives_count", str(self._db_tcp_keepalive_count))
            if self._db_tcp_user_timeout_sec > 0:
                server_settings.setdefault("tcp_user_timeout", str(int(self._db_tcp_user_timeout_sec * 1000)))
        if server_settings:
            pool_params['server_settings'] = server_settings

        return pool_params

    async def _configure_connection(self, conn: asyncpg.Connection) -> None:
        """
        Включает TCP keepalive на сокете соединения.

        Прикладных таймаутов недостаточно: если сокет к БД умер молча, отмена
        зависшего запроса сама уходит в тот же мёртвый сокет (asyncpg шлёт ROLLBACK
        при выходе из транзакции), и ожидание не заканчивается никогда. Обрыв должен
        обнаруживаться на уровне ОС, а не приложения.
        """
        if self._db_tcp_keepalive_idle_sec <= 0:
            return
        try:
            sock = conn._transport.get_extra_info("socket")
            if sock is None or sock.family not in (socket.AF_INET, socket.AF_INET6):
                return

            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            for opt_name, value in (
                ("TCP_KEEPIDLE", self._db_tcp_keepalive_idle_sec),
                ("TCP_KEEPINTVL", self._db_tcp_keepalive_interval_sec),
                ("TCP_KEEPCNT", self._db_tcp_keepalive_count),
            ):
                opt = getattr(socket, opt_name, None)
                if opt is not None:
                    sock.setsockopt(socket.IPPROTO_TCP, opt, value)

            # TCP_USER_TIMEOUT ограничивает время неподтверждённой отправки и потому
            # ловит обрыв даже посреди активной записи, когда keepalive не работает.
            user_timeout = getattr(socket, "TCP_USER_TIMEOUT", None)
            if user_timeout is not None and self._db_tcp_user_timeout_sec > 0:
                sock.setsockopt(
                    socket.IPPROTO_TCP,
                    user_timeout,
                    int(self._db_tcp_user_timeout_sec * 1000),
                )
        except Exception as e:
            # Настройка сокета не должна мешать работе с БД
            self.logger.warning("Failed to set TCP keepalive on database socket: %r", e)

    @staticmethod
    def _is_pool_open(pool: Optional[asyncpg.Pool]) -> bool:
        return pool is not None and not pool._closed and not getattr(pool, "_closing", False)

    def _effective_command_timeout_sec(self) -> Optional[float]:
        """
        command_timeout пула не должен быть короче бюджета флаша: иначе asyncpg
        оборвёт INSERT раньше прикладного history_flush_timeout_sec.
        """
        candidates = [
            value
            for value in (self._db_command_timeout_sec, self._history_flush_timeout_sec)
            if value is not None and float(value) > 0
        ]
        return max(candidates) if candidates else None

    def _flush_op_timeout_sec(self) -> Optional[float]:
        if self._history_flush_timeout_sec > 0:
            return float(self._history_flush_timeout_sec)
        return self._db_query_timeout_sec

    def _buffer_flush_timeout_sec(self) -> float:
        """Внешний потолок буфера: две попытки флаша плюс ожидание замка реконнекта."""
        flush = self._history_flush_timeout_sec
        if flush <= 0:
            return 0.0
        return 2.0 * flush + float(self._db_lock_wait_timeout_sec)

    def _terminate_connection(self, conn: Any) -> None:
        if conn is None:
            return
        try:
            conn.terminate()
        except Exception as e:
            self.logger.warning("Failed to terminate PostgreSQL connection after failed flush: %r", e)

    @asynccontextmanager
    async def _flush_on_connection(self, pool: asyncpg.Pool):
        """
        Соединение для флаша: при таймауте/отмене рвём сокет, а не ждём ROLLBACK
        на уже закрытом коннекте (asyncpg: cannot call Transaction.__aexit__).
        """
        timeout = self._flush_op_timeout_sec()
        conn = await pool.acquire(timeout=timeout)
        terminated = False
        transaction = conn.transaction()
        try:
            await transaction.start()
            try:
                yield conn
                await transaction.commit()
            except (asyncio.TimeoutError, TimeoutError, asyncio.CancelledError):
                terminated = True
                self._terminate_connection(conn)
                raise
            except Exception:
                try:
                    await transaction.rollback()
                except Exception as rollback_err:
                    self.logger.warning(
                        "Rollback after failed flush failed: %r; terminating connection",
                        rollback_err,
                    )
                    terminated = True
                    self._terminate_connection(conn)
                raise
        finally:
            if not terminated:
                try:
                    await pool.release(conn)
                except Exception as e:
                    self.logger.warning("Failed to release PostgreSQL connection after flush: %r", e)
                    self._terminate_connection(conn)

    async def _run_db_operation(
        self,
        awaitable: Any,
        operation: str,
        *,
        timeout: Optional[float] = None,
        layer: str = "query",
    ) -> Any:
        if timeout is None:
            timeout = self._db_query_timeout_sec
        try:
            if timeout is None or timeout <= 0:
                return await awaitable
            return await asyncio.wait_for(awaitable, timeout=timeout)
        except asyncio.TimeoutError as e:
            self._perf_inc("db_operation_timeouts_total")
            if str(e).strip():
                self.logger.error("PostgreSQL %s timed out: %s", operation, e)
                raise
            self.logger.error(
                "PostgreSQL %s timed out after %.1f seconds (layer=%s)",
                operation,
                timeout,
                layer,
            )
            raise TimeoutError(
                f"{operation} timed out after {timeout:.1f}s (layer={layer})"
            ) from None

    async def _close_pool_with_timeout(self, pool: Optional[asyncpg.Pool], reason: str) -> None:
        if pool is None:
            return
        try:
            async with asyncio.timeout(self._db_pool_close_timeout_sec):
                # Пул уже снят с публикации. В asyncpg close() ждёт только
                # выданные соединения, поэтому сначала даём очереди acquire
                # доработать на старом пуле в рамках того же бюджета времени.
                while pool.get_size() > pool.get_idle_size():
                    await asyncio.sleep(0.01)
                await pool.close()
        except asyncio.CancelledError:
            pool.terminate()
            raise
        except asyncio.TimeoutError:
            self.logger.warning(
                "Timed out closing PostgreSQL pool during %s after %.1f seconds; terminating connections",
                reason,
                self._db_pool_close_timeout_sec,
            )
            pool.terminate()
        except Exception as e:
            self.logger.warning("Error closing PostgreSQL pool during %s: %r", reason, e, exc_info=True)
            pool.terminate()

    @asynccontextmanager
    async def _bounded_lock(self, lock: asyncio.Lock, what: str):
        """
        Захват замка с ограничением по времени. Без него ожидание замка,
        удерживаемого зависшим реконнектом, не заканчивается никогда, а наружу
        это выглядит как «историзация молча перестала писать».
        """
        try:
            async with asyncio.timeout(self._db_lock_wait_timeout_sec):
                await lock.acquire()
        except TimeoutError:
            self._perf_inc("db_pool_wait_timeouts_total")
            self.logger.error(
                "Timed out after %.1fs waiting for %s; database operation aborted",
                self._db_lock_wait_timeout_sec,
                what,
            )
            raise
        try:
            yield
        finally:
            lock.release()

    async def _create_pool_with_timeout(self, reason: str) -> asyncpg.Pool:
        pool_params = self._build_pool_params()
        connect = pool_params.get("connect") or asyncpg.connect
        init = pool_params.pop("init")

        # В asyncpg 0.31 ожидающие acquire проходят проверку _closing ДО
        # ожидания очереди. При close() они могут заново открыть уже закрытые
        # соединения. Также gather прогрева не отменяет соседей при ошибке.
        async def connect_if_open(*args, **kwargs):
            if pool.is_closing():
                raise asyncpg.InterfaceError("pool is closing")
            conn = await connect(*args, **kwargs)
            try:
                if init and not pool.is_closing():
                    await init(conn)
                if pool.is_closing():
                    raise asyncpg.InterfaceError("pool closed during connect")
            except (Exception, asyncio.CancelledError):
                conn.terminate()
                raise
            return conn

        pool_params["connect"] = connect_if_open
        # create_pool возвращает awaitable Pool. Сохраняем его до await,
        # чтобы при частичном старте закрыть уже открывшиеся соединения.
        pool = asyncpg.create_pool(**pool_params)
        try:
            async with asyncio.timeout(self._db_pool_create_timeout_sec):
                ready = await pool
                if self._stopping:
                    raise RuntimeError("HistoryTimescale is stopping")
                return ready
        except (Exception, asyncio.CancelledError) as exc:
            pool.terminate()
            if isinstance(exc, TimeoutError):
                self._perf_inc("db_pool_wait_timeouts_total")
                self.logger.error(
                    "Timed out after %.1fs creating PostgreSQL pool during %s",
                    self._db_pool_create_timeout_sec,
                    reason,
                )
            raise

    async def _ensure_pool(self) -> None:
        """
        Гарантирует наличие рабочего пула соединений.

        Пул считается непригодным, если он закрыт или находится в процессе закрытия.
        """
        if self._stopping:
            raise RuntimeError("HistoryTimescale is stopping")
        if self._is_pool_open(self._pool):
            return
        async with self._bounded_lock(self._pool_lock, "pool lock"):
            if self._stopping:
                raise RuntimeError("HistoryTimescale is stopping")
            if self._is_pool_open(self._pool):
                return
            self._pool = await self._create_pool_with_timeout("ensure_pool")
            self.logger.info("Connection pool created")

    async def _is_pool_healthy(self) -> Optional[bool]:
        """None означает, что для проверки не хватило свободного соединения."""
        try:
            await self._ensure_pool()
            pool = self._pool
            if pool.get_size() == pool.get_max_size() and pool.get_idle_size() == 0:
                return None

            async def _op() -> Any:
                async with pool.acquire(timeout=self._db_query_timeout_sec) as conn:
                    return await conn.fetchval('SELECT 1', timeout=self._db_query_timeout_sec)
            val = await self._run_db_operation(_op(), "healthcheck")
            return val == 1
        except asyncpg.TooManyConnectionsError:
            return None if self._is_pool_open(self._pool) else False
        except Exception as e:
            # Логируем технические детали неудачной проверки соединения с PostgreSQL
            conn_params = getattr(self, "_conn_params", {}) or {}
            self.logger.debug(
                "PostgreSQL healthcheck failed (db=%s, user=%s, host=%s, port=%s): %r",
                conn_params.get("database"),
                conn_params.get("user"),
                conn_params.get("host"),
                conn_params.get("port"),
                e,
            )
            return False

    async def _reconnect_monitor(self) -> None:
        """
        Фоновый монитор состояния подключения к PostgreSQL.

        Периодически выполняет healthcheck и при необходимости вызывает _force_reconnect.
        Все неожиданные ошибки внутри цикла логируются, чтобы корутина не «исчезала» тихо.
        """
        delay = self._reconnect_min_delay
        while not self._stop_event.is_set():
            try:
                checked_pool = self._pool
                healthy = await self._is_pool_healthy()
                if healthy is False and self._was_healthy and self._is_pool_open(checked_pool):
                    # После длительной паузы event loop локальный таймер может
                    # сработать до обработки уже пришедшего ответа PostgreSQL.
                    if self._pool is not checked_pool or self._stop_event.is_set():
                        continue
                    healthy = await self._is_pool_healthy()
                if healthy is None:
                    await asyncio.sleep(self._reconnect_min_delay)
                    continue
                if not healthy and self._pool is not checked_pool and self._is_pool_open(self._pool):
                    continue
                if healthy:
                    if not self._was_healthy:
                        # Соединение с PostgreSQL восстановлено
                        now = datetime.now(timezone.utc)
                        conn_params = getattr(self, "_conn_params", {}) or {}
                        if self._db_unavailable_since is not None:
                            outage = now - self._db_unavailable_since
                            self.logger.info(
                                "PostgreSQL connection restored (db=%s, user=%s, host=%s, port=%s) "
                                "after %.1f seconds of unavailability",
                                conn_params.get("database"),
                                conn_params.get("user"),
                                conn_params.get("host"),
                                conn_params.get("port"),
                                outage.total_seconds(),
                            )
                        else:
                            self.logger.info(
                                "PostgreSQL connection restored (db=%s, user=%s, host=%s, port=%s)",
                                conn_params.get("database"),
                                conn_params.get("user"),
                                conn_params.get("host"),
                                conn_params.get("port"),
                            )
                        self._was_healthy = True
                        self._reset_outage_stats()
                        # Сбрасываем таймер аггрегированного логирования реконнекта
                        self._last_reconnect_outage_log_at = None
                    delay = self._reconnect_min_delay
                    try:
                        await asyncio.wait_for(self._stop_event.wait(), timeout=5.0)
                    except asyncio.TimeoutError:
                        pass
                    continue

                # Соединение нездорово — начинаем или продолжаем попытки реконнекта
                now = datetime.now(timezone.utc)
                conn_params = getattr(self, "_conn_params", {}) or {}
                # Фиксируем момент начала недоступности, если ещё не зафиксирован
                if self._db_unavailable_since is None:
                    self._db_unavailable_since = now

                if self._was_healthy:
                    # Первый переход в состояние недоступности
                    self.logger.error(
                        "PostgreSQL became unreachable (db=%s, user=%s, host=%s, port=%s). "
                        "Starting reconnect attempts.",
                        conn_params.get("database"),
                        conn_params.get("user"),
                        conn_params.get("host"),
                        conn_params.get("port"),
                    )
                else:
                    self.logger.warning(
                        "PostgreSQL is still unhealthy, will continue reconnect attempts "
                        "(db=%s, host=%s, port=%s).",
                        conn_params.get("database"),
                        conn_params.get("host"),
                        conn_params.get("port"),
                    )
                self._was_healthy = False
                # Периодическое агрегированное сообщение о длительной недоступности PostgreSQL
                if self._db_unavailable_since is not None:
                    outage = now - self._db_unavailable_since
                    if outage >= timedelta(minutes=1):
                        if (
                            self._last_reconnect_outage_log_at is None
                            or (now - self._last_reconnect_outage_log_at) >= timedelta(minutes=1)
                        ):
                            self._last_reconnect_outage_log_at = now
                            self.logger.error(
                                "PostgreSQL has been unreachable for %.1f seconds "
                                "(db=%s, user=%s, host=%s, port=%s). Reconnect attempts continue.",
                                outage.total_seconds(),
                                conn_params.get("database"),
                                conn_params.get("user"),
                                conn_params.get("host"),
                                conn_params.get("port"),
                            )

                try:
                    await self._force_reconnect(checked_pool)
                    self.logger.info("Reconnected to database successfully")
                    delay = self._reconnect_min_delay
                except Exception as e:
                    # _force_reconnect уже залогировал critical, здесь фиксируем, что монитор продолжает попытки
                    self.logger.error(f"Reconnect attempt failed in monitor: {e}")
                    jitter = random.uniform(0, 0.3 * delay)
                    await asyncio.sleep(delay + jitter)
                    delay = min(delay * 2, self._reconnect_max_delay)
            except asyncio.CancelledError:
                # Нормальное завершение по stop()
                break
            except Exception as e:
                # Любая неожиданная ошибка внутри монитора — логируем и продолжаем,
                # чтобы корутина не завершилась тихо.
                self.logger.error("Reconnect monitor unexpected error: %r", e, exc_info=True)
                jitter = random.uniform(0, 0.3 * delay)
                await asyncio.sleep(delay + jitter)

    def _log_connection_restored_if_needed(self) -> None:
        """
        Фиксирует в логе восстановление подключения к PostgreSQL,
        если ранее оно считалось недоступным.

        Этот метод вызывается на пути успешного выполнения произвольного SQL‑запроса,
        чтобы гарантировать появление сообщения «соединение восстановлено» даже
        если это произошло не через фоновый монитор реконнекта.
        """
        if self._was_healthy:
            return

        now = datetime.now(timezone.utc)
        conn_params = getattr(self, "_conn_params", {}) or {}

        if self._db_unavailable_since is not None:
            outage = now - self._db_unavailable_since
            self.logger.info(
                "PostgreSQL connection restored via successful query "
                "(db=%s, user=%s, host=%s, port=%s) after %.1f seconds of unavailability",
                conn_params.get("database"),
                conn_params.get("user"),
                conn_params.get("host"),
                conn_params.get("port"),
                outage.total_seconds(),
            )
        else:
            self.logger.info(
                "PostgreSQL connection restored via successful query "
                "(db=%s, user=%s, host=%s, port=%s)",
                conn_params.get("database"),
                conn_params.get("user"),
                conn_params.get("host"),
                conn_params.get("port"),
            )

        self._was_healthy = True
        self._reset_outage_stats()

    def _reset_outage_stats(self) -> None:
        if self._failed_value_saves_counter or self._failed_event_saves_counter:
            self.logger.info(
                f"During outage suppressed failures: values={self._failed_value_saves_counter}, events={self._failed_event_saves_counter}"
            )
        self._db_unavailable_since = None
        self._last_throttled_log_at = None
        self._last_reconnect_outage_log_at = None
        self._failed_value_saves_counter = 0
        self._failed_event_saves_counter = 0

    def _log_save_failure_throttled(self, kind: str, node_repr: str, error: Exception, datavalue_repr: str = None) -> None:
        now = datetime.now(timezone.utc)
        if self._db_unavailable_since is None:
            self._db_unavailable_since = now
        if kind == 'value':
            self._failed_value_saves_counter += 1
            count = self._failed_value_saves_counter
        else:
            self._failed_event_saves_counter += 1
            count = self._failed_event_saves_counter

        elapsed = now - self._db_unavailable_since
        if elapsed < timedelta(minutes=10):
            # Полная детализация в первые 10 минут
            if datavalue_repr is not None:
                self.logger.error(f"Failed to save {kind} for {node_repr}: {error} \n {datavalue_repr}")
            else:
                self.logger.error(f"Failed to save {kind} for {node_repr}: {error}")
            return

        # После 10 минут — не чаще 1 раза в 10 секунд, с агрегацией
        if self._last_throttled_log_at is None or (now - self._last_throttled_log_at) >= timedelta(seconds=10):
            self._last_throttled_log_at = now
            self.logger.error(
                f"Database still unavailable. Aggregated {kind} save failures: {count}. Latest error: {error}"
            )
            # Сбрасываем только соответствующий счётчик, чтобы считать новый интервал
            if kind == 'value':
                self._failed_value_saves_counter = 0
            else:
                self._failed_event_saves_counter = 0

    async def stop(self) -> None:
        """Остановка и закрытие пула соединений."""
        self._stop_event.set()
        for buffer in (self._value_write_buffer, self._event_write_buffer):
            if buffer is not None:
                try:
                    await buffer.stop()
                except Exception as e:
                    self.logger.warning("Error stopping history write buffer: %r", e, exc_info=True)
        self._value_write_buffer = None
        self._event_write_buffer = None
        self._stopping = True

        if self._reconnect_task and not self._reconnect_task.done():
            try:
                await asyncio.wait_for(self._reconnect_task, timeout=self._db_pool_close_timeout_sec)
            except asyncio.TimeoutError:
                self.logger.warning(
                    "Timed out stopping PostgreSQL reconnect monitor after %.1f seconds; cancelling it",
                    self._db_pool_close_timeout_sec,
                )
                self._reconnect_task.cancel()
                try:
                    await self._reconnect_task
                except asyncio.CancelledError:
                    pass
            except Exception:
                pass
        self._reconnect_task = None
        async with self._bounded_lock(self._pool_lock, "pool lock (stop)"):
            pool, self._pool = self._pool, None
            await self._close_pool_with_timeout(pool, "stop")
        self._variable_types.clear()
        self.logger.info("HistoryTimescale stopped")

    async def _prepare_retry(self, pool: asyncpg.Pool, error: Exception) -> None:
        if isinstance(error, asyncpg.TooManyConnectionsError):
            # SQLSTATE 53300 при расширении: даём другим запросам вернуть
            # уже открытое соединение в этот же пул.
            await asyncio.sleep(0.1)
            return
        await self._force_reconnect(pool)

    async def _query(self, operation: str, query: str, args: tuple, *, custom_plan: bool = False) -> Any:
        """Одна повторная попытка. При исчерпании слотов сохраняем рабочий пул."""
        for attempt in (1, 2):
            await self._ensure_pool()
            pool = self._pool

            async def run() -> Any:
                async with pool.acquire(timeout=self._db_query_timeout_sec) as conn:
                    method = getattr(conn, operation)
                    if custom_plan:
                        # Для общей формы запроса TimescaleDB вынуждена планировать
                        # все чанки. Параметры страницы известны уже при планировании
                        # custom plan. SET LOCAL не меняет другие операции пула.
                        async with conn.transaction(readonly=True):
                            await conn.execute(
                                "SET LOCAL plan_cache_mode = force_custom_plan",
                                timeout=self._db_query_timeout_sec,
                            )
                            return await method(query, *args, timeout=self._db_query_timeout_sec)
                    return await method(query, *args, timeout=self._db_query_timeout_sec)

            try:
                label = operation if attempt == 1 else f"{operation} retry"
                result = await self._run_db_operation(run(), label)
                self._log_connection_restored_if_needed()
                return result
            except Exception as exc:
                if attempt == 2:
                    self.logger.error("%s failed on retry: %s", operation, exc)
                    raise
                if isinstance(exc, TimeoutError):
                    await self._force_reconnect(pool)
                    raise
                self.logger.warning("%s failed, will retry: %s", operation, exc)
                await self._prepare_retry(pool, exc)

    async def _execute(self, query: str, *args) -> Any:
        return await self._query("execute", query, args)

    async def _fetch(self, query: str, *args, custom_plan: bool = False) -> List[asyncpg.Record]:
        return await self._query("fetch", query, args, custom_plan=custom_plan)

    async def _fetchval(self, query: str, *args) -> Any:
        return await self._query("fetchval", query, args)

    async def _fetchrow(self, query: str, *args) -> Optional[asyncpg.Record]:
        return await self._query("fetchrow", query, args)

    async def _force_reconnect(self, failed_pool: Optional[asyncpg.Pool] = None) -> None:
        """
        Полное пересоздание пула соединений.

        Старый пул закрывается синхронно, чтобы избежать гонок состояний
        внутри asyncpg (ошибки вида «another operation is in progress»).
        """
        async with self._bounded_lock(self._reconnect_lock, "reconnect lock (force_reconnect)"):
            # _ensure_pool и stop используют тот же замок на всём переходе.
            # Иначе во время close() можно создать и сразу потерять второй пул.
            async with self._bounded_lock(self._pool_lock, "pool lock (recreate)"):
                if self._stopping:
                    raise RuntimeError("HistoryTimescale is stopping")
                if failed_pool is not None and self._pool is not failed_pool and self._is_pool_open(self._pool):
                    self._perf_inc("db_reconnect_skipped_total")
                    self.logger.warning("Skipping PostgreSQL reconnect: pool was already replaced")
                    return

                old_pool, self._pool = self._pool, None
                await self._close_pool_with_timeout(old_pool, "reconnect")
                if self._stopping:
                    raise RuntimeError("HistoryTimescale is stopping")
                try:
                    self._pool = await self._create_pool_with_timeout("force_reconnect")
                    self._perf_inc("db_reconnects_total")
                    self.logger.info("Connection pool recreated successfully after failure")
                except Exception as e:
                    self.logger.critical(f"Force reconnect failed, database remains unavailable: {e}")
                    raise

    async def _index_state(self, index_name: str) -> Optional[bool]:
        """None — индекса нет, True — валиден, False — остался от прерванной онлайн-сборки."""
        val = await self._fetchval(
            """
            SELECT i.indisvalid
            FROM pg_index i
            JOIN pg_class c ON c.oid = i.indexrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2
            """,
            self._schema,
            index_name,
        )
        return None if val is None else bool(val)

    async def _index_exists(self, index_name: str) -> bool:
        return await self._index_state(index_name) is True

    async def _table_is_empty(self, table: str) -> bool:
        val = await self._fetchval(
            f'SELECT NOT EXISTS (SELECT 1 FROM "{self._schema}"."{table}" LIMIT 1)'
        )
        return bool(val)

    async def _is_hypertable(self, table: str) -> bool:
        try:
            val = await self._fetchval(
                """
                SELECT 1 FROM timescaledb_information.hypertables
                WHERE hypertable_schema = $1 AND hypertable_name = $2
                """,
                self._schema,
                table,
            )
        except Exception:
            return False
        return val is not None

    async def _ensure_index(self, index_name: str, sql: str) -> None:
        """
        Создаёт индекс только если его ещё нет. CREATE INDEX IF NOT EXISTS
        на горячей таблице всё равно ждёт AccessExclusive/ShareLock за живым
        INSERT и блокирует новые записи. Таймаут или lock на старте не валят процесс.

        При ensure_indexes_on_startup=False индекс по непустой таблице не строится:
        его собирают онлайн заранее (uapg.maintenance.online_indexes).
        """
        try:
            state = await self._index_state(index_name)
            if state is True:
                self._startup_indexes_missing.pop(index_name, None)
                return
            spec = find_index_spec(index_name)
            if not self._ensure_indexes_on_startup and spec is not None:
                if not await self._table_is_empty(spec.table):
                    online_sql = spec.create_sql(
                        self._schema,
                        online=True,
                        hypertable=await self._is_hypertable(spec.table),
                    )
                    self._startup_indexes_missing[index_name] = online_sql
                    self.logger.warning(
                        "Missing index %s is not built on startup (ensure_indexes_on_startup=False); "
                        "build it online: uapg indexes apply, or %s",
                        index_name,
                        online_sql,
                    )
                    return
            if state is False:
                self.logger.warning("Dropping invalid index %s before rebuild", index_name)
                await self._execute(f'DROP INDEX IF EXISTS "{self._schema}"."{index_name}"')
            await self._execute(sql)
            self._startup_indexes_missing.pop(index_name, None)
        except (asyncio.TimeoutError, TimeoutError) as e:
            self.logger.warning(
                "Skipping missing index %s during startup after timeout: %s",
                index_name,
                e,
            )
        except Exception as e:
            self.logger.warning(
                "Skipping missing index %s during startup: %s",
                index_name,
                e,
            )

    async def _report_obsolete_indexes(self) -> None:
        """Сообщить об индексах, которые uapg больше не ожидает.

        Старт их не удаляет: `DROP INDEX` необратим, а снаружи по этим индексам могут
        ходить чужие запросы и дашборды, про которые код ничего не знает. Это та же
        позиция, что и для дорогой сборки индексов, — инструмент в CLI, решение за
        оператором.
        """
        self._startup_indexes_obsolete.clear()
        # Список гипертаблиц берём одним запросом и только когда расширение есть.
        # Иначе обращение к timescaledb_information на чистом PostgreSQL бросает внутри
        # _fetchval, а тот вызывает _force_reconnect — и старт пересоздавал бы пул по
        # разу на каждый индекс.
        hypertables: set = set()
        try:
            if await self._timescaledb_available():
                rows = await self._fetch(
                    "SELECT hypertable_name FROM timescaledb_information.hypertables"
                    " WHERE hypertable_schema = $1",
                    self._schema,
                )
                hypertables = {str(r["hypertable_name"]) for r in rows}
        except Exception as e:
            self.logger.debug("Cannot list hypertables for obsolete index report: %r", e)

        for spec in OBSOLETE_INDEX_SPECS:
            try:
                if await self._index_state(spec.name) is None:
                    continue
                self._startup_indexes_obsolete[spec.name] = spec.drop_sql(
                    self._schema, online=True, hypertable=spec.table in hypertables
                )
            except Exception as e:
                self.logger.debug("Cannot check obsolete index %s: %r", spec.name, e)
                return
        if self._startup_indexes_obsolete:
            self.logger.warning(
                "Found %d obsolete index(es) uapg no longer needs: %s. "
                "Drop them online: uapg indexes apply --drop-obsolete",
                len(self._startup_indexes_obsolete),
                ", ".join(sorted(self._startup_indexes_obsolete)),
            )

    @staticmethod
    def _default_seed_row() -> Tuple[int, int, bytes]:
        """(statuscode, varianttype, variantbinary) строки-сида без значения: Null-вариант
        со статусом BadWaitingForInitialData. Единственный источник для сидов."""
        variant = ua.Variant(None)
        return status_from_datavalue(None), variant.VariantType.value, variant_to_binary(variant)

    def _default_seed_datavalue(self) -> ua.DataValue:
        """DataValue, который read_last_values отдаёт для переменной без значения."""
        statuscode, _, binary = self._default_seed_row()
        now = datetime.now(timezone.utc)
        return ua.DataValue(
            Value=variant_from_binary(Buffer(binary)),
            StatusCode_=ua.StatusCode(decode_status(statuscode)),
            SourceTimestamp=now,
            ServerTimestamp=now,
        )

    async def _repair_last_value_rows(self) -> int:
        """
        Досоздаёт строки-сиды для зарегистрированных переменных без строки в
        variables_last_value. Один set-based запрос по двум обычным таблицам, к
        hypertable не обращается. Идемпотентен: готовые строки не трогает
        (ON CONFLICT DO NOTHING), на втором запуске вставляет 0.

        Returns:
            Число вставленных строк.
        """
        statuscode, varianttype, binary = self._default_seed_row()
        seeded = await self._fetchval(f'''
            WITH ins AS (
                INSERT INTO "{self._schema}".variables_last_value
                    (variable_id, sourcetimestamp, servertimestamp, statuscode,
                     varianttype, variantbinary, is_seed)
                SELECT m.variable_id, NOW(), NOW(), $1, $2, $3, TRUE
                FROM "{self._schema}".variable_metadata m
                LEFT JOIN "{self._schema}".variables_last_value lv ON lv.variable_id = m.variable_id
                WHERE lv.variable_id IS NULL
                ON CONFLICT (variable_id) DO NOTHING
                RETURNING 1
            )
            SELECT count(*) FROM ins
        ''', statuscode, varianttype, binary)
        seeded = int(seeded or 0)
        if seeded:
            self._cache_stats["last_values_seeded"] += seeded
            self.logger.info(
                "variables_last_value: %d registered variables had no row, seeded "
                "(is_seed=TRUE; backfill_last_values will refine them from history)",
                seeded,
            )
        return seeded

    async def _seed_registered(self, node_ids: List[ua.NodeId]) -> None:
        """Создаёт строку последнего значения для только что зарегистрированных узлов.
        Сбой не отменяет регистрацию: следующий старт досоздаст строки ремонтом."""
        for i in range(0, len(node_ids), 5000):
            part = node_ids[i:i + 5000]
            try:
                await self.seed_last_values([(n, None) for n in part])
            except Exception as e:
                self.logger.warning("Cannot seed variables_last_value for %d new nodes: %r", len(part), e)

    async def _create_metadata_tables(self) -> None:
        """Создание единых таблиц для историзации в указанной схеме."""
        try:
            # Создаем схему если она не существует
            await self._execute(f'CREATE SCHEMA IF NOT EXISTS "{self._schema}"')
            
                        # Единая таблица для всех переменных
            await self._execute(f'''
                CREATE TABLE IF NOT EXISTS "{self._schema}".variables_history (
                    id BIGSERIAL,
                    variable_id BIGINT NOT NULL,
                    servertimestamp TIMESTAMPTZ NOT NULL,
                    sourcetimestamp TIMESTAMPTZ NOT NULL,
                    statuscode INTEGER,
                    varianttype INTEGER,
                    variantbinary BYTEA,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                )
            ''')

            # Единая таблица для всех событий
            await self._execute(f'''
                CREATE TABLE IF NOT EXISTS "{self._schema}".events_history (
                    id BIGSERIAL,
                    source_id BIGINT NOT NULL,
                    event_type_id BIGINT NOT NULL,
                    event_timestamp TIMESTAMPTZ NOT NULL,
                    event_data JSONB,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                )
            ''')

            # Таблица метаданных переменных
            await self._execute(f'''
                CREATE TABLE IF NOT EXISTS "{self._schema}".variable_metadata (
                    id BIGSERIAL PRIMARY KEY,
                    variable_id BIGINT GENERATED ALWAYS AS (id) STORED,
                    node_id TEXT NOT NULL,
                    data_type TEXT,
                    retention_period INTERVAL,
                    max_records INTEGER,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    updated_at TIMESTAMPTZ DEFAULT NOW(),
                    UNIQUE(variable_id)
                )
            ''')

            # Таблица источников событий
            await self._execute(f'''
                CREATE TABLE IF NOT EXISTS "{self._schema}".event_sources (
                    id BIGSERIAL PRIMARY KEY,
                    source_id BIGINT GENERATED ALWAYS AS (id) STORED,
                    source_node_id TEXT NOT NULL,
                    retention_period INTERVAL,
                    max_records INTEGER,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    updated_at TIMESTAMPTZ DEFAULT NOW(),
                    UNIQUE(source_id)
                )
            ''')

            # Таблица типов событий
            await self._execute(f'''
                CREATE TABLE IF NOT EXISTS "{self._schema}".event_types (
                    id BIGSERIAL PRIMARY KEY,
                    event_type_id BIGINT GENERATED ALWAYS AS (id) STORED,
                    event_type_name TEXT NOT NULL,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    updated_at TIMESTAMPTZ DEFAULT NOW(),
                    UNIQUE(event_type_id)
                )
            ''')
            
            # Таблица кэша последних значений переменных.
            # Инвариант: для каждой зарегистрированной переменной здесь есть строка
            # (см. seed_last_values) — чтение последних значений не обращается к истории.
            # is_seed=TRUE — строка-дефолт, ещё не сверенная с историей
            # (снимается реальной записью значения или backfill_last_values).
            await self._execute(f'''
                CREATE TABLE IF NOT EXISTS "{self._schema}".variables_last_value (
                    variable_id BIGINT PRIMARY KEY,
                    sourcetimestamp TIMESTAMPTZ NOT NULL,
                    servertimestamp TIMESTAMPTZ NOT NULL,
                    statuscode INTEGER NOT NULL,
                    varianttype INTEGER NOT NULL,
                    variantbinary BYTEA NOT NULL,
                    updated_at TIMESTAMPTZ DEFAULT NOW()
                )
            ''')
            await self._execute(f'''
                ALTER TABLE "{self._schema}".variables_last_value
                ADD COLUMN IF NOT EXISTS is_seed BOOLEAN NOT NULL DEFAULT FALSE
            ''')

            # Инвариант «у каждой зарегистрированной переменной есть строка» до этой версии
            # нигде не исполнялся, поэтому в существующих базах он нарушен.
            await self._repair_last_value_rows()

            # Колонка value хранила str() от значения и не читалась ни одним запросом:
            # всё восстанавливается из variantbinary. DROP COLUMN в PostgreSQL — операция
            # над метаданными, без перезаписи таблицы, и на hypertable распространяется
            # на чанки так же. Место в уже записанных страницах вернётся только при
            # VACUUM FULL.
            await self._execute(f'''
                ALTER TABLE "{self._schema}".variables_history
                DROP COLUMN IF EXISTS value
            ''')
            
            # Каталог общий с uapg.maintenance.online_indexes: старт и онлайн-сборка
            # должны видеть одинаковые имена и определения.
            for spec in CORE_INDEX_SPECS:
                await self._ensure_index(spec.name, spec.create_sql(self._schema))
            await self._report_obsolete_indexes()
            
            self.logger.info(f"Unified history tables created successfully in schema '{self._schema}'")
            
            # Настраиваем TimescaleDB hypertables после создания всех индексов
            await self._setup_timescale_hypertable(f'{self._schema}.variables_history', 'sourcetimestamp', 'variable_id', 128)
            await self._setup_timescale_hypertable(f'{self._schema}.events_history', 'event_timestamp', 'source_id', 64)

            # Настраиваем глобальную retention policy (если задана)
            await self._ensure_global_retention_policies()
        except Exception as e:
            self.logger.error(f"Failed to create unified history tables: {e}")
            raise

    async def _setup_timescale_hypertable(self, table: str, partition_column: str, space_partition_column: Optional[str] = None, space_partitions: Optional[int] = None) -> None:
        """
        Настройка TimescaleDB hypertable с возможностью дополнительного партиционирования.
        
        Args:
            table: Имя таблицы
            partition_column: Колонка для временного партиционирования
            space_partition_column: Дополнительная колонка для пространственного партиционирования (TimescaleDB 2+)
            space_partitions: Количество партиций для space-измерения (1..32767)
        """
        try:
            # Проверяем, доступно ли расширение TimescaleDB
            extension_check = await self._fetchval("SELECT COUNT(*) FROM pg_extension WHERE extname = 'timescaledb'")
            if extension_check == 0:
                self.logger.warning("TimescaleDB extension not found. Creating regular table without hypertable.")
                return
            
            # Проверяем версию TimescaleDB
            timescale_version = await self._fetchval("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'")
            if timescale_version:
                major_version = int(timescale_version.split('.')[0])
                if major_version >= 2 and space_partition_column:
                    # Устанавливаем дефолт для количества партиций, если не задано
                    partitions = space_partitions if (space_partitions and 1 <= space_partitions <= 32767) else 32
                    await self._execute(
                        f"SELECT create_hypertable('{table}', '{partition_column}', partitioning_column => '{space_partition_column}', number_partitions => {partitions}, if_not_exists => TRUE)"
                    )
                    self.logger.info(f"TimescaleDB hypertable created for table {table} with space partitioning on {space_partition_column} (number_partitions={partitions})")
                else:
                    # Стандартное партиционирование только по времени
                    await self._execute(
                        f"SELECT create_hypertable('{table}', '{partition_column}', if_not_exists => TRUE)"
                    )
                    self.logger.info(f"TimescaleDB hypertable created for table {table}")
            else:
                # Fallback для старых версий
                await self._execute(
                    f"SELECT create_hypertable('{table}', '{partition_column}', if_not_exists => TRUE)"
                )
                self.logger.info(f"TimescaleDB hypertable created for table {table}")
        except Exception as e:
            self.logger.warning(f"Failed to create TimescaleDB hypertable for table {table}: {e}")
            self.logger.info("Continuing with regular table (without TimescaleDB optimization)")

    def _get_effective_retention_period(self, requested: Optional[timedelta]) -> Optional[timedelta]:
        """
        Вычисляет эффективный retention_period для узла/источника событий.

        Правило:
        - если глобальный период не задан — используем requested как есть;
        - если глобальный задан:
          - requested is None или requested >= global → используем global;
          - иначе → используем requested.
        """
        global_period = self._global_retention_period
        if global_period is None:
            return requested
        if requested is None:
            return global_period
        try:
            return requested if requested < global_period else global_period
        except Exception:
            # На всякий случай (если прилетел неожиданный тип)
            return global_period

    async def _timescaledb_available(self) -> bool:
        """True если расширение TimescaleDB установлено в текущей БД."""
        try:
            extension_check = await self._fetchval("SELECT COUNT(*) FROM pg_extension WHERE extname = 'timescaledb'")
            return bool(extension_check and int(extension_check) > 0)
        except Exception:
            return False

    async def _setup_retention_policy(self, table_name: str, drop_after: timedelta) -> None:
        """
        Идемпотентно обеспечивает наличие TimescaleDB retention policy для hypertable.

        Args:
            table_name: имя таблицы без схемы (например, 'variables_history')
            drop_after: interval хранения (chunks старше now()-drop_after будут удаляться)
        """
        if drop_after is None:
            return
        if drop_after.total_seconds() <= 0:
            self.logger.warning(f"Global retention period must be >0, got {drop_after}. Skipping policy setup.")
            return

        if not await self._timescaledb_available():
            # Нет Timescale — ничего не делаем
            return

        drop_after_seconds = int(drop_after.total_seconds())
        try:
            await self._execute(
                "SELECT add_retention_policy("
                "  format('%I.%I', $1::text, $2::text)::regclass, "
                "  drop_after => make_interval(secs => $3::integer), "
                "  if_not_exists => TRUE"
                ")",
                self._schema,
                table_name,
                drop_after_seconds,
            )
            self.logger.info(
                f"Retention policy ensured for {self._schema}.{table_name}: drop_after={drop_after_seconds}s"
            )
        except Exception as e:
            # Не критично для работы — предупреждаем и продолжаем
            self.logger.warning(f"Failed to ensure retention policy for {self._schema}.{table_name}: {e}")

    async def _ensure_global_retention_policies(self) -> None:
        """Настраивает глобальную retention policy для таблиц *history (если задано)."""
        if self._global_retention_period is None:
            return
        await self._setup_retention_policy("variables_history", self._global_retention_period)
        await self._setup_retention_policy("events_history", self._global_retention_period)

    async def reapply_global_retention_policy(
        self,
        period: Optional[timedelta] = None,
        *,
        drop_immediately: bool = False,
    ) -> None:
        """
        Принудительная переустановка глобальной retention policy для hypertables.

        Использование:
        - вызвать после `await init()`
        - при смене `global_retention_period` в рантайме, чтобы обновить Timescale policy без перезапуска

        Args:
            period: новый глобальный период. Если None — используется текущий self._global_retention_period.
                Если итоговый период None — политика будет удалена (глобальный лимит отключён).
            drop_immediately: если True и период задан — выполнить разовый drop_chunks, чтобы
                уменьшение retention применилось сразу (а не по расписанию фоновой job).
        """
        await self._ensure_pool()

        if not await self._timescaledb_available():
            self.logger.warning("TimescaleDB extension not found. Cannot (re)apply retention policies.")
            return

        if period is not None:
            self._global_retention_period = period

        effective = self._global_retention_period

        async def _remove(table: str) -> None:
            await self._execute(
                "SELECT remove_retention_policy(format('%I.%I', $1::text, $2::text)::regclass, if_exists => TRUE)",
                self._schema,
                table,
            )

        async def _add(table: str, td: timedelta) -> None:
            secs = int(td.total_seconds())
            await self._execute(
                "SELECT add_retention_policy("
                "  format('%I.%I', $1::text, $2::text)::regclass, "
                "  drop_after => make_interval(secs => $3::integer), "
                "  if_not_exists => FALSE"
                ")",
                self._schema,
                table,
                secs,
            )
            if drop_immediately:
                await self._execute(
                    "SELECT drop_chunks("
                    "  format('%I.%I', $1::text, $2::text)::regclass, "
                    "  older_than => make_interval(secs => $3::integer)"
                    ")",
                    self._schema,
                    table,
                    secs,
                )

        for t in ("variables_history", "events_history"):
            try:
                await _remove(t)
                if effective is not None:
                    if effective.total_seconds() <= 0:
                        raise ValueError(f"Global retention period must be >0, got {effective}")
                    await _add(t, effective)
            except Exception as e:
                self.logger.warning(f"Failed to reapply retention policy for {self._schema}.{t}: {e}")

        # Обновим OPC UA витрину настроек, если она включена
        await self.refresh_history_settings_nodes()

    async def _flush_variable_batch(self, items: List[VariableWriteItem]) -> None:
        """
        Флаш батча значений переменных в таблицы variables_history и variables_last_value.
        """
        if not items:
            return

        history_params = [
            (
                it.variable_id,
                it.server_timestamp,
                it.source_timestamp,
                it.status_code,
                it.variant_type,
                it.variant_binary,
            )
            for it in items
        ]

        last_value_params = [
            (
                it.variable_id,
                it.source_timestamp,
                it.server_timestamp,
                it.status_code,
                it.variant_type,
                it.variant_binary,
            )
            for it in items
        ]

        flush_timeout = self._flush_op_timeout_sec()
        # Две попытки: первая — с текущим пулом, вторая — после реконнекта
        # (таймаут обрабатывается так же, как ошибка SQL; батч не выбрасывается сразу).
        for attempt in (1, 2):
            await self._ensure_pool()
            failed_pool = self._pool
            try:
                async def _op() -> None:
                    async with self._flush_on_connection(failed_pool) as conn:
                        insert_started_at = time.perf_counter()
                        await conn.executemany(
                            f'INSERT INTO "{self._schema}".variables_history '
                            f'(variable_id, servertimestamp, sourcetimestamp, statuscode, varianttype, variantbinary) '
                            f'VALUES ($1, $2, $3, $4, $5, $6) '
                            f'ON CONFLICT (variable_id, sourcetimestamp) DO NOTHING',
                            history_params,
                            timeout=flush_timeout,
                        )
                        self._perf_observe_ms(
                            "variable_insert_history",
                            (time.perf_counter() - insert_started_at) * 1000.0,
                        )

                        upsert_started_at = time.perf_counter()
                        await conn.executemany(
                            f'''
                            INSERT INTO "{self._schema}".variables_last_value
                                (variable_id, sourcetimestamp, servertimestamp, statuscode, varianttype, variantbinary)
                            VALUES ($1, $2, $3, $4, $5, $6)
                            ON CONFLICT (variable_id) DO UPDATE
                                SET sourcetimestamp = EXCLUDED.sourcetimestamp,
                                    servertimestamp = EXCLUDED.servertimestamp,
                                    statuscode = EXCLUDED.statuscode,
                                    varianttype = EXCLUDED.varianttype,
                                    variantbinary = EXCLUDED.variantbinary,
                                    is_seed = FALSE,
                                    updated_at = NOW()
                                WHERE "{self._schema}".variables_last_value.is_seed
                                   OR "{self._schema}".variables_last_value.sourcetimestamp <= EXCLUDED.sourcetimestamp
                            ''',
                            last_value_params,
                            timeout=flush_timeout,
                        )
                        self._perf_observe_ms(
                            "variable_upsert_last_value",
                            (time.perf_counter() - upsert_started_at) * 1000.0,
                        )
                flush_started_at = time.perf_counter()
                await self._run_db_operation(
                    _op(),
                    "flush variable batch",
                    timeout=flush_timeout,
                    layer="flush",
                )
                self._perf_observe_ms(
                    "variable_flush_total",
                    (time.perf_counter() - flush_started_at) * 1000.0,
                )

                self._log_connection_restored_if_needed()

                for it in items:
                    self._update_last_values_cache(it.variable_id, it.datavalue)
                return
            except Exception as e:
                if attempt == 1:
                    self.logger.error(
                        "Flush variable batch failed, will retry: %s",
                        e,
                    )
                    await self._prepare_retry(failed_pool, e)
                else:
                    self.logger.error("Flush variable batch failed after reconnect: %s", e)
                    raise

    async def _flush_event_batch(self, items: List[EventWriteItem]) -> None:
        """
        Флаш батча событий в таблицу events_history.
        """
        if not items:
            return

        params = [
            (
                it.source_db_id,
                it.event_type_id,
                it.event_timestamp,
                it.event_data_json,
            )
            for it in items
        ]

        flush_timeout = self._flush_op_timeout_sec()
        for attempt in (1, 2):
            await self._ensure_pool()
            failed_pool = self._pool
            try:
                async def _op() -> None:
                    async with self._flush_on_connection(failed_pool) as conn:
                        insert_started_at = time.perf_counter()
                        await conn.executemany(
                            f'INSERT INTO "{self._schema}".events_history '
                            f'(source_id, event_type_id, event_timestamp, event_data) '
                            f'VALUES ($1, $2, $3, $4) '
                            f'ON CONFLICT (source_id, event_timestamp) DO NOTHING',
                            params,
                            timeout=flush_timeout,
                        )
                        self._perf_observe_ms(
                            "event_insert_history",
                            (time.perf_counter() - insert_started_at) * 1000.0,
                        )
                flush_started_at = time.perf_counter()
                await self._run_db_operation(
                    _op(),
                    "flush event batch",
                    timeout=flush_timeout,
                    layer="flush",
                )
                self._perf_observe_ms(
                    "event_flush_total",
                    (time.perf_counter() - flush_started_at) * 1000.0,
                )
                return
            except Exception as e:
                if attempt == 1:
                    self.logger.error(
                        "Flush event batch failed, will retry: %s",
                        e,
                    )
                    await self._prepare_retry(failed_pool, e)
                else:
                    self.logger.error("Flush event batch failed after reconnect: %s", e)
                    raise

    async def _save_variable_metadata(self, node_id: ua.NodeId, period: Optional[timedelta], count: int) -> int:
        """
        Сохранение метаданных переменной.

        Args:
            node_id: Идентификатор узла
            period: Период хранения
            count: Максимальное количество записей

        Returns:
            int: variable_id для использования в таблице истории
        """
        # Сохраняем метаданные переменной (используем INSERT ... RETURNING для получения ID)
        # Создаем полное имя узла для уникальной идентификации
        node_id_str = self._format_node_id(node_id)
        
        # При регистрации переменной тип данных пока неизвестен
        # Будет обновлен при первом сохранении значения
        data_type = "Unknown"

        # Приводим период хранения к глобальному максимуму (если задан)
        period = self._get_effective_retention_period(period)
        
        result = await self._fetchval(f'''
            INSERT INTO "{self._schema}".variable_metadata (node_id, data_type, retention_period, max_records)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (node_id) DO UPDATE SET
                retention_period = EXCLUDED.retention_period,
                max_records = EXCLUDED.max_records,
                updated_at = NOW()
            RETURNING variable_id
        ''', node_id_str, data_type, period, count)

        if result is None:
            # Если не удалось вставить, получаем существующий ID
            result = await self._fetchval(f'''
                SELECT variable_id FROM "{self._schema}".variable_metadata
                WHERE node_id = $1
                LIMIT 1
            ''', node_id_str)
        
        # Обновляем кэш метаданных
        if result is not None:
            self._variable_metadata_cache[node_id_str] = result
        
        return result

    async def _save_event_source(self, source_id: ua.NodeId, period: Optional[timedelta], count: int) -> int:
        """
        Сохранение источника событий.

        Args:
            source_id: Идентификатор источника событий
            period: Период хранения
            count: Максимальное количество записей

        Returns:
            int: source_id для использования в таблице истории
        """
        source_node_id_str = self._format_node_id(source_id)

        # Приводим период хранения к глобальному максимуму (если задан)
        period = self._get_effective_retention_period(period)
        
        result = await self._fetchval(f'''
            INSERT INTO "{self._schema}".event_sources (source_node_id, retention_period, max_records)
            VALUES ($1, $2, $3)
            ON CONFLICT (source_node_id) DO UPDATE SET
                retention_period = EXCLUDED.retention_period,
                max_records = EXCLUDED.max_records,
                updated_at = NOW()
            RETURNING source_id
        ''', source_node_id_str, period, count)

        if result is None:
            # Если не удалось вставить, получаем существующий ID
            result = await self._fetchval(f'''
                SELECT source_id FROM "{self._schema}".event_sources
                WHERE source_node_id = $1
                LIMIT 1
            ''', source_node_id_str)
        
        # Обновляем кэш источников событий
        if result is not None:
            self._event_source_cache[source_node_id_str] = result
        
        return result

    async def _save_event_metadata(self, event_type: ua.NodeId, source_id: ua.NodeId, fields: List[str], period: Optional[timedelta], count: int) -> Tuple[int, int]:
        """
        Сохранение метаданных события.

        Args:
            event_type: Тип события
            source_id: Идентификатор источника
            fields: Список расширенных полей события
            period: Период хранения
            count: Максимальное количество записей

        Returns:
            Tuple[int, int]: (source_id, event_type_id) для использования в таблице истории
        """
        # Сначала создаем или получаем источник событий
        source_db_id = await self._save_event_source(source_id, period, count)
        
        # Теперь создаем запись для типа события
        event_type_name = self._format_node_id(event_type)
        
        event_db_id = await self._fetchval(f'''
            INSERT INTO "{self._schema}".event_types (event_type_name)
            VALUES ($1)
            ON CONFLICT (event_type_name) DO UPDATE SET
                updated_at = NOW()
            RETURNING event_type_id
        ''', event_type_name)

        if event_db_id is None:
            # Если не удалось вставить, получаем существующий ID
            event_db_id = await self._fetchval(f'''
                SELECT event_type_id FROM "{self._schema}".event_types
                WHERE event_type_name = $1
                LIMIT 1
            ''', event_type_name)
        
        # Обновляем кэш типов событий
        if event_db_id is not None:
            self._event_type_cache[event_type_name] = event_db_id
        
        return source_db_id, event_db_id

    async def _init_last_values_cache(self) -> None:
        """
        Инициализация in-memory кэша последних значений из таблицы variables_last_value.

        Загрузка выполняется пакетами, с грубой оценкой потребления памяти и
        ограничением по конфигурируемому порогу (history_last_values_cache_max_size_mb).
        """
        if not self._history_last_values_cache_enabled:
            return

        try:
            await self._ensure_pool()
            max_bytes = self._history_last_values_cache_max_size_mb * 1024 * 1024
            approx_bytes = 0
            batch_size = max(1, self._history_last_values_init_batch_size)
            offset = 0
            total_loaded = 0

            async with self._pool.acquire(timeout=self._db_query_timeout_sec) as conn:
                # Пытаемся оценить размер таблицы на стороне БД
                try:
                    rel_name = f'{self._schema}.variables_last_value'
                    rel_size = await conn.fetchval(
                        "SELECT pg_total_relation_size($1::regclass)",
                        rel_name,
                        timeout=self._db_query_timeout_sec,
                    )
                    if rel_size is not None:
                        approx_mb = rel_size / (1024 * 1024)
                        limit_mb = max_bytes / (1024 * 1024)
                        self.logger.info(
                            "Estimated relation size for %s: %.1f MB (cache limit %.1f MB)",
                            rel_name,
                            approx_mb,
                            limit_mb,
                        )
                except Exception as e:
                    self.logger.debug(f"Failed to estimate variables_last_value size: {e}")

                while True:
                    rows = await conn.fetch(
                        f'''
                        SELECT variable_id, sourcetimestamp, servertimestamp,
                               statuscode, varianttype, variantbinary
                        FROM "{self._schema}".variables_last_value
                        ORDER BY variable_id
                        LIMIT $1 OFFSET $2
                        ''',
                        batch_size,
                        offset,
                        timeout=self._db_query_timeout_sec,
                    )
                    if not rows:
                        break

                    for row in rows:
                        vid = row["variable_id"]
                        dv = ua.DataValue(
                            Value=variant_from_binary(Buffer(row["variantbinary"])),
                            StatusCode_=ua.StatusCode(decode_status(row["statuscode"])),
                            SourceTimestamp=row["sourcetimestamp"],
                            ServerTimestamp=row["servertimestamp"],
                        )
                        self._last_values_cache[vid] = dv
                        total_loaded += 1

                        # Грубая оценка потребления памяти: размер бинарника + константа
                        vb = row["variantbinary"] or b""
                        approx_bytes += len(vb) + 128
                        if approx_bytes >= max_bytes:
                            self.logger.warning(
                                "Last values cache memory limit reached (%.1f MB), "
                                "stopping further loading (loaded %d entries)",
                                approx_bytes / (1024 * 1024),
                                total_loaded,
                            )
                            return

                    offset += len(rows)

            self.logger.info(
                "Last values cache initialized: %d entries (approx %.1f MB)",
                total_loaded,
                approx_bytes / (1024 * 1024),
            )
        except Exception as e:
            self.logger.error(f"Failed to initialize last values cache: {e}")

    async def _init_metadata_cache(self) -> None:
        """
        Инициализация кэша метаданных переменных (node_id -> variable_id).

        Загружаем идентификаторы и типы из таблицы variable_metadata
        пакетами, с ограничением по максимальному числу строк.
        """
        if not self._history_metadata_cache_enabled:
            return

        try:
            await self._ensure_pool()
            max_rows = max(1, self._history_metadata_cache_init_max_rows)
            batch_size = min(10000, max_rows)
            total_loaded = 0
            last_variable_id = 0

            async with self._pool.acquire(timeout=self._db_query_timeout_sec) as conn:
                while total_loaded < max_rows:
                    rows = await conn.fetch(
                        f'''
                        SELECT node_id, variable_id, data_type
                        FROM "{self._schema}".variable_metadata
                        WHERE variable_id > $1
                        ORDER BY variable_id
                        LIMIT $2
                        ''',
                        last_variable_id,
                        min(batch_size, max_rows - total_loaded),
                        timeout=self._db_query_timeout_sec,
                    )
                    if not rows:
                        break

                    for row in rows:
                        node_id_str = row["node_id"]
                        vid = row["variable_id"]
                        self._variable_metadata_cache[node_id_str] = vid
                        self._variable_types[vid] = row["data_type"]
                        total_loaded += 1
                        last_variable_id = vid
                        if total_loaded >= max_rows:
                            break

            self.logger.info(
                "Variable metadata cache initialized: %d entries (limit %d)",
                total_loaded,
                max_rows,
            )
        except Exception as e:
            self.logger.error(f"Failed to initialize variable metadata cache: {e}")

    def _extract_variant_values(self, event_data: dict) -> dict:
        """
        Извлекает значения из Variant объектов для JSON сериализации.
        Преобразует все несериализуемые типы в сериализуемые.
        
        Args:
            event_data: Словарь с данными события, содержащий Variant объекты
            
        Returns:
            Словарь с извлеченными значениями, готовыми для JSON сериализации
        """
        extracted = {}
        for key, value in event_data.items():
            if hasattr(value, 'Value'):
                # Если это Variant, извлекаем значение и рекурсивно обрабатываем
                extracted[key] = self._make_json_serializable(value.Value)
            else:
                # Если не Variant, обрабатываем значение
                extracted[key] = self._make_json_serializable(value)
        return extracted

    def _make_json_serializable(self, value: Any) -> Any:
        """
        Преобразует значение в JSON-сериализуемый тип.
        
        Args:
            value: Значение для преобразования
            
        Returns:
            JSON-сериализуемое значение
        """
        if value is None:
            return None

    def _update_last_values_cache(self, variable_id: int, datavalue: ua.DataValue) -> None:
        """
        Обновление in-memory кэша последних значений.

        Используется как при инициализации из БД, так и при новых записях.
        """
        if not self._history_last_values_cache_enabled:
            return
        if variable_id is None or datavalue is None:
            return
        previous = self._last_values_cache.get(variable_id)
        if (previous is not None and previous.SourceTimestamp and datavalue.SourceTimestamp
                and previous.StatusCode.value != ua.StatusCodes.BadWaitingForInitialData):
            old = previous.SourceTimestamp
            new = datavalue.SourceTimestamp
            if old.tzinfo is None:
                old = old.replace(tzinfo=timezone.utc)
            if new.tzinfo is None:
                new = new.replace(tzinfo=timezone.utc)
            if old > new:
                return
        self._last_values_cache[variable_id] = datavalue

    def _event_to_binary_map(self, ev_dict: dict) -> dict:
        import base64
        result = {}
        for key, variant in ev_dict.items():
            try:
                # Диагностика для ExtensionObject
                if hasattr(variant, 'VariantType') and variant.VariantType == ua.VariantType.ExtensionObject:
                    #self.logger.debug(f"_event_to_binary_map: Processing ExtensionObject for key '{key}': {variant.Value}")
                    try:
                        binary_data = variant_to_binary(variant)
                        #self.logger.debug(f"_event_to_binary_map: variant_to_binary success for '{key}', binary length: {len(binary_data)}")
                        result[key] = f"base64:{base64.b64encode(binary_data).decode('utf-8')}"
                    except Exception as e:
                        self.logger.error(f"_event_to_binary_map: variant_to_binary failed for '{key}': {e}")
                        result[key] = None
                else:
                    # Обычная обработка для не-ExtensionObject
                    binary_data = variant_to_binary(variant)
                    result[key] = f"base64:{base64.b64encode(binary_data).decode('utf-8')}"
            except Exception as e:
                self.logger.error(f"_event_to_binary_map: Failed to process key '{key}' with value {variant}: {e}")
                # На всякий случай, если вдруг попадётся не Variant
                try:
                    binary_data = variant_to_binary(ua.Variant(variant))
                    result[key] = f"base64:{base64.b64encode(binary_data).decode('utf-8')}"
                except Exception as e2:
                    self.logger.error(f"_event_to_binary_map: Fallback also failed for '{key}': {e2}")
                    result[key] = None
        return result

    def _binary_map_to_event_values(self, data: dict) -> dict:
        import base64
        result = {}
        for key, b64s in data.items():
            try:
                if b64s is None:
                    self.logger.debug(f"_binary_map_to_event_values: Skipping None value for key '{key}'")
                    result[key] = None
                    continue
                    
                if not isinstance(b64s, str) or not b64s.startswith('base64:'):
                    self.logger.debug(f"_binary_map_to_event_values: Non-base64 value for key '{key}': {type(b64s)} - {b64s}")
                    result[key] = b64s
                    continue
                    
                raw = base64.b64decode(b64s[7:])
                self.logger.debug(f"_binary_map_to_event_values: Decoded binary for key '{key}', length: {len(raw)}")
                
                v = variant_from_binary(Buffer(raw))
                self.logger.debug(f"_binary_map_to_event_values: variant_from_binary success for '{key}': {v}")
                
                # Диагностика для ExtensionObject
                if hasattr(v, 'VariantType') and v.VariantType == ua.VariantType.ExtensionObject:
                    self.logger.debug(f"_binary_map_to_event_values: Recovered ExtensionObject for key '{key}': {v.Value}")
                
                result[key] = v
            except Exception as e:
                self.logger.error(f"_binary_map_to_event_values: Failed to process key '{key}' with value {b64s}: {e}")
                # Фоллбэк: вернуть None
                result[key] = None
        return result

    async def _get_event_fields(self, evtypes: List[ua.NodeId]) -> List[str]:
        """
        Получение полей событий из типов узлов.
        
        Args:
            evtypes: Список типов событий
            
        Returns:
            Список имен полей событий
        """
        ev_aggregate_fields = []
        for event_type in evtypes:
            if isinstance(event_type, ua.NodeId):
                self.logger.warning(
                    "Cannot introspect event fields from NodeId %s without server Node; "
                    "pass asyncua Node from historize_event",
                    event_type,
                )
                continue
            ev_aggregate_fields.extend(await get_event_properties_from_type_node(event_type))
        ev_fields = []
        for field in set(ev_aggregate_fields):
            ev_fields.append((await field.read_display_name()).Text)
        return ev_fields
    
    async def new_historized_node(
        self,
        node_id: ua.NodeId,
        period: Optional[timedelta],
        count: int = 0
    ) -> None:
        """
        Регистрация нового узла для историзации в единой таблице.
        Таблица уже создана при инициализации.

        Args:
            node_id: Идентификатор узла OPC UA
            period: Период хранения данных (None для бесконечного хранения)
            count: Максимальное количество записей (0 для неограниченного)
        """
        #self.logger.debug("new_historized_node: node_id=%s period=%s count=%s",node_id, period, count,)

        try:
            effective_period = self._get_effective_retention_period(period)
            node_id_str = self._format_node_id(node_id)
            # Если variable_id уже есть в кэше метаданных (прогревается из БД при init),
            # upsert не нужен: retention применяется глобально через Timescale policy,
            # а data_type обновляется при сохранении значения.
            variable_id = self._variable_metadata_cache.get(node_id_str)
            is_new = variable_id is None
            if is_new:
                variable_id = await self._save_variable_metadata(node_id, effective_period, count)

            # Сохраняем mapping node_id -> variable_id для быстрого доступа
            self._datachanges_period[node_id] = (effective_period, count, variable_id)

            # Инвариант: у каждой зарегистрированной переменной есть строка последнего
            # значения. Известные из кэша получили её при старте (_repair_last_value_rows).
            if is_new:
                await self._seed_registered([node_id])

            if self.suppress_initial_datachange:
                self._pending_initial_datachange_skip[node_id_str] = True

            #self.logger.info(f"Variable node {node_id} registered for historization in unified table (variable_id: {variable_id})")
        except Exception as e:
            self.logger.error(f"Failed to register variable node {node_id}: {e}")
            raise

    async def new_historized_nodes(
        self,
        node_ids: List[ua.NodeId],
        period: Optional[timedelta],
        count: int = 0
    ) -> None:
        """
        Батчевая регистрация узлов для историзации: один SQL-запрос на все узлы,
        отсутствующие в кэше метаданных, вместо upsert-роундтрипа на каждый узел.

        Семантика идентична последовательным вызовам new_historized_node()
        с одинаковыми period/count.

        Args:
            node_ids: Список идентификаторов узлов OPC UA
            period: Период хранения данных (None для бесконечного хранения)
            count: Максимальное количество записей (0 для неограниченного)
        """
        effective_period = self._get_effective_retention_period(period)

        # Дедупликация по строковому node_id с сохранением порядка
        pairs: List[Tuple[ua.NodeId, str]] = []
        seen: set = set()
        for node_id in node_ids:
            node_id_str = self._format_node_id(node_id)
            if node_id_str in seen:
                continue
            seen.add(node_id_str)
            pairs.append((node_id, node_id_str))

        to_upsert = [node_id_str for _, node_id_str in pairs
                     if node_id_str not in self._variable_metadata_cache]
        if to_upsert:
            # data_type при конфликте не сбрасываем в 'Unknown': реальный тип
            # уже определён при сохранении значений и не должен теряться
            rows = await self._fetch(f'''
                INSERT INTO "{self._schema}".variable_metadata (node_id, data_type, retention_period, max_records)
                SELECT t.node_id, 'Unknown', $2, $3
                FROM unnest($1::text[]) AS t(node_id)
                ON CONFLICT (node_id) DO UPDATE SET
                    retention_period = EXCLUDED.retention_period,
                    max_records = EXCLUDED.max_records,
                    updated_at = NOW()
                RETURNING node_id, variable_id
            ''', to_upsert, effective_period, count)
            for row in rows:
                self._variable_metadata_cache[row["node_id"]] = row["variable_id"]

        # Инвариант «у переменной есть строка в variables_last_value»: сеем одним батчем
        # всё, что было записано в variable_metadata этим вызовом. Идемпотентно.
        upserted = set(to_upsert)
        await self._seed_registered(
            [n for n, node_id_str in pairs
             if node_id_str in upserted and node_id_str in self._variable_metadata_cache]
        )

        missing: List[ua.NodeId] = []
        registered = 0
        for node_id, node_id_str in pairs:
            variable_id = self._variable_metadata_cache.get(node_id_str)
            if variable_id is None:
                missing.append(node_id)
                continue
            self._datachanges_period[node_id] = (effective_period, count, variable_id)
            if self.suppress_initial_datachange:
                self._pending_initial_datachange_skip[node_id_str] = True
            registered += 1

        # Фоллбэк на поштучную регистрацию (не должен срабатывать в норме)
        for node_id in missing:
            await self.new_historized_node(node_id, period, count)

        self.logger.info(
            "Bulk historized-node registration: %d nodes (%d upserted, %d fallback)",
            registered + len(missing), len(to_upsert), len(missing),
        )

    async def new_historized_event(
        self,
        source_id: ua.NodeId,
        evtypes: List[ua.NodeId],
        period: Optional[timedelta],
        count: int = 0
    ) -> None:
        """
        Регистрация нового источника событий для историзации в единой таблице.
        Таблица уже создана при инициализации.

        Args:
            source_id: Идентификатор источника событий
            evtypes: Список типов событий
            period: Период хранения данных (None для бесконечного хранения)
            count: Максимальное количество записей (0 для неограниченного)
        """
        self.logger.debug(
            "new_historized_event: source_id=%s evtypes=%s period=%s count=%s",
            source_id, evtypes, period, count,
        )

        try:
            evtypes_raw = evtypes
            source_id = _coerce_node_id(source_id)
            evtypes = [_coerce_node_id(event_type) for event_type in evtypes_raw]
            effective_period = self._get_effective_retention_period(period)
            # Поля читаем из asyncua Node до приведения к NodeId
            ev_fields = await self._get_event_fields(evtypes_raw)
            self._event_fields[source_id] = ev_fields

            # Сохраняем метаданные для каждого типа события и получаем IDs
            event_ids = {}
            for event_type in evtypes:
                source_db_id, event_db_id = await self._save_event_metadata(event_type, source_id, ev_fields, effective_period, count)
                event_ids[event_type] = (source_db_id, event_db_id)

            # Сохраняем mapping source_id -> (period, count, source_db_id, event_ids)
            self._datachanges_period[source_id] = (effective_period, count, source_db_id, event_ids)

            self.logger.info(f"Event source {source_id} registered for historization in unified table (source_id: {source_db_id})")
        except Exception as e:
            self.logger.error(f"Failed to register event source {source_id}: {e}")
            raise
    
    async def _sync_variable_type(self, variable_id: int, data_type: str) -> None:
        if data_type == "Unknown":
            return
        async with self._type_locks[variable_id % len(self._type_locks)]:
            if self._variable_types.get(variable_id) == data_type:
                return
            self._variable_types.pop(variable_id, None)
            await self._execute(f'''
                UPDATE "{self._schema}".variable_metadata
                SET data_type = $1, updated_at = NOW()
                WHERE variable_id = $2 AND data_type IS DISTINCT FROM $1
            ''', data_type, variable_id)
            if self._history_metadata_cache_enabled:
                self._variable_types[variable_id] = data_type

    async def _replay_variables(self, payloads: List[str]) -> None:
        items = []
        types = {}
        for payload in payloads:
            node, source, server, status, encoded, data_type = json.loads(payload)
            vid = self._variable_metadata_cache.get(node)
            if vid is None:
                vid = await self._fetchval(
                    f'SELECT variable_id FROM "{self._schema}".variable_metadata WHERE node_id=$1', node,
                )
                if vid is None:
                    vid = await self._save_variable_metadata(node, None, 0)
                self._variable_metadata_cache[node] = vid
            binary = base64.b64decode(encoded, validate=True)
            dv = ua.DataValue(
                Value=variant_from_binary(Buffer(binary)),
                StatusCode_=ua.StatusCode(decode_status(status)),
                SourceTimestamp=datetime.fromisoformat(source),
                ServerTimestamp=datetime.fromisoformat(server),
            )
            items.append(VariableWriteItem(
                vid, node, dv.SourceTimestamp, dv.ServerTimestamp, status,
                int(dv.Value.VariantType), binary, self._build_group_key_from_node_id(node), dv,
            ))
            types[vid] = data_type
        for vid, data_type in types.items():
            await self._sync_variable_type(vid, data_type)
        await self._flush_variable_batch(items)

    async def _replay_events(self, payloads: List[str]) -> None:
        items = []
        for payload in payloads:
            source, event_type, stamp, fields = json.loads(payload)
            sid = self._event_source_cache.get(source)
            if sid is None:
                sid = await self._fetchval(
                    f'SELECT source_id FROM "{self._schema}".event_sources WHERE source_node_id=$1', source,
                )
                if sid is None:
                    sid = await self._save_event_source(source, None, 0)
                self._event_source_cache[source] = sid
            eid = self._event_type_cache.get(event_type)
            if eid is None:
                eid = await self._fetchval(
                    f'SELECT event_type_id FROM "{self._schema}".event_types WHERE event_type_name=$1', event_type,
                )
                if eid is None:
                    sid, eid = await self._save_event_metadata(event_type, source, [], None, 0)
                self._event_type_cache[event_type] = eid
            items.append(EventWriteItem(
                sid, eid, datetime.fromisoformat(stamp), json.dumps(fields),
                self._build_group_key_from_node_id(source),
            ))
        await self._flush_event_batch(items)

    async def save_node_value(self, node_id: ua.NodeId, datavalue: ua.DataValue) -> None:
        """
        Сохранение значения узла в единую таблицу истории переменных.

        Args:
            node_id: Идентификатор узла OPC UA
            datavalue: Значение данных для сохранения
        """
        #self.logger.debug(
        #    "save_node_value: node_id=%s source_ts=%s server_ts=%s status=%s",
        #    node_id, getattr(datavalue, 'SourceTimestamp', None), getattr(datavalue, 'ServerTimestamp', None), getattr(datavalue, 'StatusCode', None),
        #)
        self._perf_inc("save_node_value_calls_total")

        node_id_str = self._format_node_id(node_id)

        if self.suppress_initial_datachange:
            # Подавляем первое уведомление после подписки, чтобы не перезаписывать данные из БД
            if self._pending_initial_datachange_skip.pop(node_id_str, False):
                #self.logger.debug("save_node_value: suppressed initial datachange for %s", node_id_str)
                return
        else:
            # Если подавление выключено, очищаем возможный накопленный флаг
            self._pending_initial_datachange_skip.pop(node_id_str, None)

        if self._history_spool_dir:
            # До локального COMMIT никаких обращений к PostgreSQL, даже при
            # первом появлении узла. На диске сохраняется стабильный NodeId.
            now = datetime.now(timezone.utc)
            payload = json.dumps([
                node_id_str, (datavalue.SourceTimestamp or datavalue.ServerTimestamp or now).isoformat(),
                (datavalue.ServerTimestamp or now).isoformat(), status_from_datavalue(datavalue),
                base64.b64encode(variant_to_binary(datavalue.Value)).decode("ascii"),
                self._get_node_data_type(node_id, datavalue),
            ])
            await self._value_write_buffer.enqueue(
                payload, sync=self._history_write_read_consistency_mode == "global",
            )
            self._update_last_values_cache(self._variable_metadata_cache.get(node_id_str), datavalue)
            return

        try:
            # Получаем variable_id из mapping
            node_data = self._datachanges_period.get(node_id)
            if node_data is None:
                variable_id = None
            else:
                # Проверяем формат данных
                if len(node_data) == 3:
                    period, count, variable_id = node_data
                elif len(node_data) == 4:
                    # Формат для событий: (period, count, source_db_id, event_ids)
                    self.logger.warning(f"Node {node_id} is registered as event source, not variable")
                    return
                else:
                    self.logger.warning(f"Unexpected data format for node {node_id}: {node_data}")
                    return
                    
            if variable_id is None:
                # Если mapping не найден, пробуем получить метаданные из кэша/БД
                cached_vid = self._variable_metadata_cache.get(node_id_str)
                if cached_vid is not None:
                    self._cache_stats["variable_metadata_hits"] += 1
                else:
                    self._cache_stats["variable_metadata_misses"] += 1

                meta_row = await self._fetchrow(f'''
                    SELECT variable_id, retention_period, max_records
                    FROM "{self._schema}".variable_metadata
                    WHERE node_id = $1
                    LIMIT 1
                ''', node_id_str)

                if meta_row is not None:
                    variable_id = int(meta_row["variable_id"])
                    period = meta_row["retention_period"]
                    count = int(meta_row["max_records"] or 0)
                else:
                    # Если метаданные не найдены, создаем их (с учетом глобального retention)
                    effective_period = self._get_effective_retention_period(None)
                    variable_id = await self._save_variable_metadata(node_id, effective_period, 0)
                    period = effective_period
                    count = 0

                # Обновляем in-memory mapping и кэш метаданных
                self._datachanges_period[node_id] = (period, count, variable_id)
                self._variable_metadata_cache[node_id_str] = variable_id

            # Подготовка данных для записи
            variant_type = int(datavalue.Value.VariantType)
            variant_binary = variant_to_binary(datavalue.Value)

            # Обновляем in-memory кэш последних значений (read-after-write внутри процесса)
            self._update_last_values_cache(variable_id, datavalue)

            if self._history_write_batch_enabled and self._value_write_buffer is not None:
                # Батчированная запись через HistoryWriteBuffer
                node_id_str = self._format_node_id(node_id)
                group_key = self._build_group_key_from_node_id(node_id_str)
                item = VariableWriteItem(
                    variable_id=variable_id,
                    node_id_str=node_id_str,
                    source_timestamp=datavalue.SourceTimestamp,
                    server_timestamp=datavalue.ServerTimestamp,
                    status_code=status_from_datavalue(datavalue),
                    variant_type=variant_type,
                    variant_binary=variant_binary,
                    group_key=group_key,
                    datavalue=datavalue,
                )
                # В режиме global ожидаем завершения флаша
                sync = self._history_write_read_consistency_mode == "global"
                await self._value_write_buffer.enqueue(item, sync=sync)
            else:
                # Синхронная запись как раньше (без батчирования)
                await self._execute(
                    f'INSERT INTO "{self._schema}".variables_history (variable_id, servertimestamp, sourcetimestamp, statuscode, varianttype, variantbinary) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (variable_id, sourcetimestamp) DO NOTHING',
                    variable_id,
                    datavalue.ServerTimestamp,
                    datavalue.SourceTimestamp,
                    status_from_datavalue(datavalue),
                    variant_type,
                    variant_binary,
                )

                await self._execute(f'''
                    INSERT INTO "{self._schema}".variables_last_value
                    (variable_id, sourcetimestamp, servertimestamp, statuscode, varianttype, variantbinary)
                    VALUES ($1, $2, $3, $4, $5, $6)
                    ON CONFLICT (variable_id) DO UPDATE
                        SET sourcetimestamp = EXCLUDED.sourcetimestamp,
                            servertimestamp = EXCLUDED.servertimestamp,
                            statuscode = EXCLUDED.statuscode,
                            varianttype = EXCLUDED.varianttype,
                            variantbinary = EXCLUDED.variantbinary,
                            is_seed = FALSE,
                            updated_at = NOW()
                        WHERE "{self._schema}".variables_last_value.is_seed
                           OR "{self._schema}".variables_last_value.sourcetimestamp <= EXCLUDED.sourcetimestamp
                ''', variable_id, datavalue.SourceTimestamp, datavalue.ServerTimestamp,
                    status_from_datavalue(datavalue), variant_type, variant_binary)

            # Пакетная запись не должна занимать по соединению на каждое измерение.
            await self._sync_variable_type(variable_id, self._get_node_data_type(node_id, datavalue))

        except Exception as e:
            self._perf_inc("save_node_value_errors_total")
            # Антиспам логирование при длительной недоступности БД
            self._log_save_failure_throttled('value', str(node_id), e, str(datavalue))
    
    async def save_event(self, event: Any) -> None:
        """
        Сохранение события в единую таблицу истории событий.

        Args:
            event: Событие OPC UA для сохранения
        """
        #self.logger.debug(f"save_event: {type(event)}")
        #self.logger.debug(f"save_event: {dir(event)}")
        #self.logger.debug(f"save_event: {event.get_event_props_as_fields_dict()}")
        self._perf_inc("save_event_calls_total")

        if event is None or not hasattr(event, 'SourceNode') or event.SourceNode is None:
            self.logger.error("save_event: invalid event")
            return

        event_type = getattr(event, 'EventType', None)

        if event_type is None:
            self.logger.error("save_event: event.EventType is None")
            return

        if self._history_spool_dir:
            stamp = getattr(event, 'Time', None) or getattr(event, 'time', None) or datetime.now(timezone.utc)
            fields = event.get_event_props_as_fields_dict() if hasattr(event, 'get_event_props_as_fields_dict') else {}
            payload = json.dumps([
                self._format_node_id(event.SourceNode), self._format_node_id(event_type),
                stamp.isoformat(), self._event_to_binary_map(fields),
            ])
            await self._event_write_buffer.enqueue(
                payload, sync=self._history_write_read_consistency_mode == "global",
            )
            return

        try:
            # Получаем source_id и event_type_id из mapping
            source_data = self._datachanges_period.get(event.SourceNode)
            if source_data is None:
                source_db_id = None
                event_db_id = None
            else:
                # Проверяем формат данных
                if len(source_data) == 4:
                    period, count, source_db_id, event_ids = source_data
                    event_db_id = event_ids.get(event_type, (None, None))[1]
                elif len(source_data) == 3:
                    # Старый формат для переменных: (period, count, variable_id)
                    self.logger.warning(f"Source {event.SourceNode} is registered as variable, not event source")
                    return
                else:
                    self.logger.warning(f"Unexpected data format for source {event.SourceNode}: {source_data}")
                    return

            if source_db_id is None or event_db_id is None:
                # Если mapping не найден, получаем IDs из кэша или базы данных
                # Сначала получаем source_id из event_sources
                source_node_id_str = self._format_node_id(event.SourceNode)
                cached_sid = self._event_source_cache.get(source_node_id_str)
                if cached_sid is not None:
                    self._cache_stats["event_source_hits"] += 1
                    source_db_id = cached_sid
                else:
                    self._cache_stats["event_source_misses"] += 1
                    source_db_id = await self._fetchval(f'''
                        SELECT source_id FROM "{self._schema}".event_sources 
                        WHERE source_node_id = $1
                        LIMIT 1
                    ''', source_node_id_str)
                
                if source_db_id is None:
                    # Если источник не найден, создаем его
                    source_db_id = await self._save_event_source(event.SourceNode, None, 0)

                # Теперь получаем event_type_id из event_types (через кэш)
                event_type_name = self._format_node_id(event_type)
                cached_eid = self._event_type_cache.get(event_type_name)
                if cached_eid is not None:
                    self._cache_stats["event_type_hits"] += 1
                    event_db_id = cached_eid
                else:
                    self._cache_stats["event_type_misses"] += 1
                    event_db_id = await self._fetchval(f'''
                        SELECT event_type_id FROM "{self._schema}".event_types 
                        WHERE event_type_name = $1
                        LIMIT 1
                    ''', event_type_name)
                
                if event_db_id is None:
                    # Если тип события не найден, создаем его
                    ev_fields = self._event_fields.get(event.SourceNode, [])
                    source_db_id, event_db_id = await self._save_event_metadata(event_type, event.SourceNode, ev_fields, None, 0)
                    if event.SourceNode not in self._datachanges_period:
                        self._datachanges_period[event.SourceNode] = (None, 0, source_db_id, {event_type: (source_db_id, event_db_id)})

            # Получаем время события
            event_time = getattr(event, 'Time', None) or getattr(event, 'time', None) or datetime.now(timezone.utc)

            # Получаем все поля события (Variant) и сериализуем в бинарь (base64)
            raw_event_data = event.get_event_props_as_fields_dict() if hasattr(event, 'get_event_props_as_fields_dict') else {}
            bin_event_data = self._event_to_binary_map(raw_event_data)

            event_data_json = json.dumps(bin_event_data)  # asyncpg требует сериализованную строку для JSONB

            if self._history_write_batch_enabled and self._event_write_buffer is not None:
                # Батчированная запись событий
                try:
                    source_node_id_str = self._format_node_id(event.SourceNode)
                except Exception:
                    source_node_id_str = str(getattr(event, "SourceNode", "unknown"))
                group_key = self._build_group_key_from_node_id(source_node_id_str)
                item = EventWriteItem(
                    source_db_id=source_db_id,
                    event_type_id=event_db_id,
                    event_timestamp=event_time,
                    event_data_json=event_data_json,
                    group_key=group_key,
                )
                sync = self._history_write_read_consistency_mode == "global"
                await self._event_write_buffer.enqueue(item, sync=sync)
            else:
                # Синхронная запись как раньше (без батчирования)
                await self._execute(
                    f'INSERT INTO "{self._schema}".events_history (source_id, event_type_id, event_timestamp, event_data) VALUES ($1, $2, $3, $4) ON CONFLICT (source_id, event_timestamp) DO NOTHING',
                    source_db_id,
                    event_db_id,
                    event_time,
                    event_data_json,
                )

        except Exception as e:
            self._perf_inc("save_event_errors_total")
            # Антиспам логирование при длительной недоступности БД
            src = getattr(event, 'SourceNode', 'unknown')
            self._log_save_failure_throttled('event', str(src), e)

    async def read_node_history(
        self,
        node_id: ua.NodeId,
        start: Optional[datetime],
        end: Optional[datetime],
        nb_values: Optional[int],
        return_bounds: bool = False
    ) -> Tuple[List[ua.DataValue], Optional[datetime]]:
        """
        Чтение истории узла из единой таблицы переменных.

        Args:
            node_id: Идентификатор узла
            start: Начальное время
            end: Конечное время
            nb_values: Количество значений
            return_bounds: Возвращать ли границы

        Returns:
            Кортеж (список значений, время продолжения)
        """
        #self.logger.debug(f"read_node_history: {node_id} {start} {end} {nb_values} {return_bounds}")
        if return_bounds:
            # Параметра нет в HistoryStorageInterface, и значения границ мы не отдаём.
            # Раньше он молча игнорировался — теперь об этом хотя бы видно в логе.
            self.logger.warning("read_node_history: return_bounds не поддерживается, игнорируется")
        key_prefix = f"var:{self._format_node_id(node_id)}"
        window = self._resolve_read_window(key_prefix, start, end, nb_values)
        start_time, end_time, order = window.start_time, window.end_time, window.order

        try:
            # Получаем variable_id
            node_data = self._datachanges_period.get(node_id)
            if node_data is None:
                variable_id = None
            else:
                # Проверяем формат данных
                if len(node_data) == 3:
                    period, count, variable_id = node_data
                elif len(node_data) == 4:
                    # Формат для событий: (period, count, source_db_id, event_ids)
                    self.logger.warning(f"Node {node_id} is registered as event source, not variable")
                    return [], None
                else:
                    self.logger.warning(f"Unexpected data format for node {node_id}: {node_data}")
                    return [], None
                    
            if variable_id is None:
                # Если mapping не найден, пробуем получить variable_id из кэша по node_id_str
                node_id_str = self._format_node_id(node_id)
                cached_vid = self._variable_metadata_cache.get(node_id_str)
                if cached_vid is not None:
                    self._cache_stats["variable_metadata_hits"] += 1
                    variable_id = cached_vid
                else:
                    self._cache_stats["variable_metadata_misses"] += 1
                    # Если в кэше нет, получаем variable_id из базы данных
                    variable_id = await self._fetchval(f'''
                        SELECT variable_id FROM "{self._schema}".variable_metadata
                        WHERE node_id = $1
                        LIMIT 1
                    ''', node_id_str)

                if variable_id is not None:
                    # Обновляем кэш
                    self._variable_metadata_cache[node_id_str] = variable_id

            if variable_id is None:
                self.logger.warning(f"No metadata found for node {node_id}")
                return [], None

            # Запрос к единой таблице переменных
            select_sql = f'''
                SELECT servertimestamp, sourcetimestamp, statuscode, variantbinary
                FROM "{self._schema}".variables_history
                WHERE variable_id = $1 AND sourcetimestamp BETWEEN $2 AND $3
                ORDER BY sourcetimestamp {order}
                LIMIT $4
            '''
            #self.logger.debug(f"read_node_history: {select_sql}")
            # LIMIT на одну строку больше страницы: лишняя строка — это и признак
            # «данные ещё есть», и источник корректной метки продолжения. Прежний код
            # запрашивал ровно limit и догадывался о продолжении по len(results) == limit,
            # поэтому исчерпанная выборка ровно в limit строк тоже отдавала метку и стоила
            # клиенту лишнего пустого round-trip.
            rows = await self._fetch(
                select_sql, variable_id, start_time, end_time, window.page_limit + 1, custom_plan=True
            )
            #self.logger.debug(f"read_node_history: {len(rows)} rows")
            cont_ts = None
            if len(rows) > window.page_limit:
                # Метка первой отвергнутой строки, а не последней отданной. Контракт
                # asyncua (history.py: «SourceTimeStamp of the last rejected DataValue»):
                # следующий запрос приходит с start = cont, а WHERE ... BETWEEN включающий,
                # так что метка последней отданной строки повторяла её на новой странице.
                # Пара (variable_id, sourcetimestamp) уникальна (idx_variables_varid_sourcets
                # + ON CONFLICT при записи), поэтому метки достаточно: ни дубликата, ни пропуска.
                cont_ts = rows[window.page_limit]['sourcetimestamp']
                rows = rows[: window.page_limit]
            # Преобразуем в DataValue
            results = []
            for row in rows:
                #self.logger.debug(f"read_node_history: {row}")
                datavalue = ua.DataValue(
                    Value=variant_from_binary(Buffer(row['variantbinary'])),
                    StatusCode_=ua.StatusCode(decode_status(row['statuscode'])),
                    SourceTimestamp=row['sourcetimestamp'],
                    ServerTimestamp=row['servertimestamp']
                )
                results.append(datavalue)
                #self.logger.debug(f"read_node_history: {datavalue}")

            cont = self._issue_continuation(key_prefix, window, cont_ts, len(results))

            #self.logger.debug(f"read_node_history: {len(results)} results")
            return results, cont

        except Exception as e:
            self.logger.error(f"Failed to read node history for {node_id}: {e}")
            return [], None

    async def read_event_history(
        self,
        source_id: ua.NodeId,
        start: Optional[datetime],
        end: Optional[datetime],
        nb_values: Optional[int],
        evfilter: Any
    ) -> Tuple[List[Any], Optional[datetime]]:
        """
        Чтение истории событий из единой таблицы событий.

        Args:
            source_id: Идентификатор источника событий
            start: Начальное время
            end: Конечное время
            nb_values: Количество значений
            evfilter: Фильтр событий

        Returns:
            Кортеж (список событий, время продолжения)
        """
        key_prefix = f"evt:{self._format_node_id(source_id)}"
        window = self._resolve_read_window(key_prefix, start, end, nb_values)
        start_time, end_time, order = window.start_time, window.end_time, window.order
        #self.logger.debug(f"read_event_history: {source_id} {start} {end} nb_values evfilter")
        try:
            # Получаем source_db_id
            source_data = self._datachanges_period.get(source_id)
            if source_data is None:
                # Если mapping не найден, пробуем получить source_db_id из кэша или базы данных
                source_node_id_str = self._format_node_id(source_id)
                cached_sid = self._event_source_cache.get(source_node_id_str)

                if cached_sid is not None:
                    self._cache_stats["event_source_hits"] += 1
                    source_db_id = cached_sid
                else:
                    self._cache_stats["event_source_misses"] += 1
                    source_db_id = await self._fetchval(f'''
                        SELECT source_id FROM "{self._schema}".event_sources 
                        WHERE source_node_id = $1
                        LIMIT 1
                    ''', source_node_id_str)

                if source_db_id is None:
                    self.logger.warning(f"No metadata found for source {source_id}")
                    return [], None
                else:
                    # Обновляем кэш
                    self._event_source_cache[source_node_id_str] = source_db_id
            else:
                # Проверяем формат данных
                if len(source_data) == 4:
                    #self.logger.debug(f"read_event_history: source_data: {source_data}")
                    period, count, source_db_id, event_ids = source_data
                    #self.logger.debug(f"read_event_history: using cached source_db_id: {source_db_id}")
                    
                elif len(source_data) == 3:
                    # Старый формат для переменных: (period, count, variable_id)
                    self.logger.warning(f"Source {source_id} is registered as variable, not event source")
                    return [], None
                else:
                    self.logger.warning(f"Unexpected data format for source {source_id}: {source_data}")
                    return [], None

            # Курсор внутри цикла до-набора — строгий предикат по той же паре колонок,
            # что и индекс (source_id, event_timestamp), поэтому остаётся индексным.
            # Два отдельных запроса, а не один с `($5 IS NULL OR ...)`: такой OR мешает
            # планировщику выбрать индекс по параметру, известному только на исполнении.
            cursor_op = ">" if order == "ASC" else "<"
            select_head = f'''
                SELECT event_timestamp, event_data
                FROM "{self._schema}".events_history
                WHERE source_id = $1 AND event_timestamp BETWEEN $2 AND $3'''
            select_tail = f'''
                ORDER BY event_timestamp {order}
                LIMIT $4
            '''
            select_sql = select_head + select_tail
            select_sql_cursor = (
                select_head
                + f'''
                  AND event_timestamp {cursor_op} $5'''
                + select_tail
            )

            # Прежний код считал условие продолжения по числу событий ПОСЛЕ фильтра,
            # сравнивая его с лимитом строк SQL. Стоило фильтру отбросить хотя бы одно
            # событие — и клиенту сообщалось, что история исчерпана, хотя за границей
            # окна оставались подходящие строки: молчаливая потеря данных. Теперь
            # страница до-набирается, а признак «есть ещё» берётся из самой выборки.
            results: List[Any] = []
            cursor_ts: Optional[datetime] = None
            cont_ts: Optional[datetime] = None
            db_exhausted = False

            for _ in range(EVENT_READ_MAX_REFILL_ITERATIONS):
                if len(results) >= window.page_limit:
                    break
                fetch_limit = window.page_limit - len(results)
                if cursor_ts is None:
                    rows = await self._fetch(
                        select_sql, source_db_id, start_time, end_time, fetch_limit + 1
                    )
                else:
                    rows = await self._fetch(
                        select_sql_cursor,
                        source_db_id,
                        start_time,
                        end_time,
                        fetch_limit + 1,
                        cursor_ts,
                    )
                if not rows:
                    db_exhausted = True
                    cont_ts = None
                    break
                if len(rows) > fetch_limit:
                    cont_ts = rows[fetch_limit]['event_timestamp']
                    rows = rows[:fetch_limit]
                else:
                    db_exhausted = True
                    cont_ts = None

                batch: List[Any] = []
                for row in rows:
                    data = row['event_data']
                    if isinstance(data, str):
                        data = json.loads(data)
                    values = self._binary_map_to_event_values(data)
                    try:
                        batch.append(Event.from_field_dict(values))
                    except Exception as e:
                        # Фоллбэк, если from_field_dict недоступен у конкретной реализации Event
                        self.logger.debug(f"read_event_history fallback: {e}")
                        self.logger.debug(f"read_event_history fallback: event: {values}")

                if self.logger.isEnabledFor(logging.DEBUG):
                    self.logger.debug(
                        "read_event_history: applying event filter %s to %d events",
                        "present" if evfilter else "absent",
                        len(batch),
                    )
                matched = apply_event_filter(batch, evfilter)
                if self.logger.isEnabledFor(logging.DEBUG):
                    self.logger.debug(
                        "read_event_history: after filter %d events (from %d)",
                        len(matched),
                        len(rows),
                    )
                results.extend(matched)
                cursor_ts = rows[-1]['event_timestamp']

                if db_exhausted:
                    break

            results = results[: window.page_limit]
            # Метка отдаётся всегда, когда выборка не исчерпана, — даже если страница
            # недобрана (фильтр съел всё или кончились итерации до-набора). Иначе
            # клиент решит, что история закончилась.
            cont = (
                None
                if db_exhausted
                else self._issue_continuation(key_prefix, window, cont_ts, len(results))
            )

            return results, cont
        except Exception as e:
            self.logger.error(f"Failed to read event history for {source_id}: {e}")
            return [], None

    @staticmethod
    def _get_bounds(
        start: Optional[datetime], 
        end: Optional[datetime], 
        nb_values: Optional[int]
    ) -> Tuple[datetime, datetime, str, int]:
        """
        Определение границ и параметров для запроса истории.
        
        Args:
            start: Начальное время
            end: Конечное время
            nb_values: Количество значений
            
        Returns:
            Кортеж (начальное время, конечное время, порядок сортировки, лимит)
        """
        order = "ASC"
        if start is None or start == ua.get_win_epoch():
            order = "DESC"
            start = ua.get_win_epoch()
        if end is None or end == ua.get_win_epoch():
            end = datetime.now(timezone.utc) + timedelta(days=1)
        if start < end:
            start_time = start
            end_time = end
        else:
            order = "DESC"
            start_time = end
            end_time = start
        limit = nb_values if nb_values else 10000

        return start_time, end_time, order, limit

    def _resolve_read_window(
        self,
        key_prefix: str,
        start: Optional[datetime],
        end: Optional[datetime],
        nb_values: Optional[int],
    ) -> ReadWindow:
        """Окно и лимит одной страницы HistoryRead, с учётом продолжения.

        Три вещи, которых не делал прежний код:

        * клиентский NumValuesPerNode зажимается потолком
          `history_read_max_response_rows` — раньше он уходил в SQL LIMIT как есть,
          и запрос на 50 000 000 значений выполнялся буквально;
        * `nb_values == 0` трактуется как «клиент лимита не задавал» (так это и
          описано в asyncua), а не как жёсткая 10000;
        * если `start` — это метка, которую мы сами выдали как continuation point,
          восстанавливаются направление, исходное окно и остаток по
          NumValuesPerNode. Без этого продолжение DESC-чтения разворачивалось в ASC:
          asyncua подставляет `start = cont`, оставляя `end` прежним, и условие
          `start < end` в `_get_bounds` выбирало другое направление.

        Промах по хранилищу (рестарт, вытеснение, протухание) не ошибка: читаем так,
        как прислал клиент.
        """
        cap = self._history_read_max_response_rows
        resumed = self._read_continuations.take(key_prefix, start)

        if resumed is not None:
            if resumed.order == "DESC":
                start_time, end_time = resumed.window_start, start
            else:
                start_time, end_time = start, resumed.window_end
            total_remaining = resumed.remaining
            page_limit = cap if total_remaining is None else min(cap, total_remaining)
            return ReadWindow(
                order=resumed.order,
                start_time=start_time,
                end_time=end_time,
                page_limit=max(1, page_limit),
                total_remaining=total_remaining,
                window_start=resumed.window_start,
                window_end=resumed.window_end,
                resumed=True,
                cursor_event_id=resumed.event_id,
            )

        start_time, end_time, order, _ = self._get_bounds(start, end, nb_values)
        total_remaining = int(nb_values) if nb_values else None
        page_limit = cap if total_remaining is None else min(cap, total_remaining)
        return ReadWindow(
            order=order,
            start_time=start_time,
            end_time=end_time,
            page_limit=max(1, page_limit),
            total_remaining=total_remaining,
            window_start=start_time,
            window_end=end_time,
        )

    def _issue_continuation(
        self,
        key_prefix: str,
        window: ReadWindow,
        cont_ts: Optional[datetime],
        returned: int,
        *,
        event_id: Optional[int] = None,
    ) -> Optional[datetime]:
        """Запомнить и вернуть метку продолжения либо None, если продолжать нечего."""
        if cont_ts is None:
            return None
        if window.exhausted_by_client_limit(returned):
            # Клиент получил ровно столько, сколько просил в NumValuesPerNode.
            return None
        self._read_continuations.put(
            key_prefix,
            cont_ts,
            ReadContinuation(
                order=window.order,
                window_start=window.window_start,
                window_end=window.window_end,
                remaining=window.next_remaining(returned),
                event_id=event_id,
            ),
        )
        return cont_ts

    async def execute_sql_delete(
        self, 
        condition: str, 
        args: Iterable, 
        table: str, 
        node_id: ua.NodeId
    ) -> None:
        """
        Выполнение SQL запроса удаления данных.
        
        Args:
            condition: SQL условие для удаления
            args: Аргументы для SQL запроса
            table: Имя таблицы (variables_history или events_history)
            node_id: Идентификатор узла для логирования
        """
        try:
            # Определяем полное имя таблицы со схемой
            if table == "variables_history":
                full_table = f'"{self._schema}".variables_history'
            elif table == "events_history":
                full_table = f'"{self._schema}".events_history'
            else:
                # Для обратной совместимости
                full_table = f'"{self._schema}".{table}'
            
            await self._execute(f'DELETE FROM {full_table} WHERE {condition}', *args)
        except Exception as e:
            self.logger.error(f"Failed to delete data for {node_id}: {e}")

    async def read_last_value(self, node_id: ua.NodeId) -> Optional[ua.DataValue]:
        """
        Быстрое получение последнего сохраненного значения переменной.
        
        Args:
            node_id: Идентификатор узла OPC UA
            
        Returns:
            Последнее значение или None если не найдено
        """
        try:
            # Получаем variable_id
            node_data = self._datachanges_period.get(node_id)
            if node_data is None:
                # Если mapping не найден, пробуем получить variable_id из кэша по node_id_str
                node_id_str = self._format_node_id(node_id)
                cached_vid = self._variable_metadata_cache.get(node_id_str)
                if cached_vid is not None:
                    self._cache_stats["variable_metadata_hits"] += 1
                    variable_id = cached_vid
                else:
                    self._cache_stats["variable_metadata_misses"] += 1
                    # Если в кэше нет, получаем variable_id из базы данных
                    variable_id = await self._fetchval(f'''
                        SELECT variable_id FROM "{self._schema}".variable_metadata
                        WHERE node_id = $1
                        LIMIT 1
                    ''', node_id_str)

                if variable_id is not None:
                    # Обновляем кэш
                    self._variable_metadata_cache[node_id_str] = variable_id
            else:
                # Проверяем формат данных
                if len(node_data) == 3:
                    period, count, variable_id = node_data
                elif len(node_data) == 4:
                    # Формат для событий: (period, count, source_db_id, event_ids)
                    self.logger.warning(f"Node {node_id} is registered as event source, not variable")
                    return None
                else:
                    self.logger.warning(f"Unexpected data format for node {node_id}: {node_data}")
                    return None
            
            if variable_id is None:
                return None

            # Пытаемся получить из in-memory кэша последних значений
            if self._history_last_values_cache_enabled:
                cached = self._last_values_cache.get(variable_id)
                if cached is not None:
                    self._cache_stats["last_values_memory_hits"] += 1
                    return cached
                else:
                    self._cache_stats["last_values_memory_misses"] += 1

            # Если в памяти нет, читаем из таблицы кэша в БД
            row = await self._fetchrow(f'''
                SELECT sourcetimestamp, servertimestamp, statuscode, varianttype, variantbinary
                FROM "{self._schema}".variables_last_value
                WHERE variable_id = $1
            ''', variable_id)
            
            if row is not None:
                # Попали в таблицу-кэш последних значений
                self._cache_stats["last_values_table_hits"] += 1
                # Преобразуем в DataValue
                return ua.DataValue(
                    Value=variant_from_binary(Buffer(row['variantbinary'])),
                    StatusCode_=ua.StatusCode(decode_status(row['statuscode'])),
                    SourceTimestamp=row['sourcetimestamp'],
                    ServerTimestamp=row['servertimestamp']
                )
            
            # Fallback: одно обращение к истории. Раньше здесь было два: первый запрос
            # шёл index-only по покрывающему индексу, второй добирал variantbinary из
            # heap — то есть первый был чистыми накладными расходами. Сортировку
            # обслуживает UNIQUE-индекс (variable_id, sourcetimestamp): btree сканируется
            # в обе стороны, в плане это Index Scan Backward. Заодно ушёл varianttype,
            # который здесь выбирался и не использовался.
            self._cache_stats["last_values_table_misses"] += 1
            row = await self._fetchrow(f'''
                SELECT sourcetimestamp, servertimestamp, statuscode, variantbinary
                FROM "{self._schema}".variables_history
                WHERE variable_id = $1
                ORDER BY sourcetimestamp DESC
                LIMIT 1
            ''', variable_id)

            if row is not None:
                self._cache_stats["last_values_history_fallbacks"] += 1
                return ua.DataValue(
                    Value=variant_from_binary(Buffer(row['variantbinary'])),
                    StatusCode_=ua.StatusCode(decode_status(row['statuscode'])),
                    SourceTimestamp=row['sourcetimestamp'],
                    ServerTimestamp=row['servertimestamp']
                )

            return None
            
        except Exception as e:
            self.logger.error(f"Failed to read last value for {node_id}: {e}")
            return None

    def _effective_lookback(self, history_lookback: Any) -> Optional[timedelta]:
        """Явный аргумент вызова (включая None) главнее умолчания конструктора."""
        if history_lookback is _LOOKBACK_UNSET:
            return self._history_last_values_lookback
        return history_lookback

    async def _fetch_last_from_history(
        self,
        conn: Any,
        variable_ids: List[int],
        since: Optional[datetime],
        timeout: float,
    ) -> list:
        """
        Последняя строка истории для каждой из variable_ids (LATERAL top-1). Идёт по
        переданному соединению с собственным timeout, мимо _run_db_operation: таймаут
        не вызывает _force_reconnect. Два текста запроса, а не `$2 IS NULL OR ...`:
        так предикат по времени остаётся простым и TimescaleDB отсекает чанки.
        """
        if since is not None:
            return await conn.fetch(f'''
                SELECT v.variable_id, h.sourcetimestamp, h.servertimestamp,
                       h.statuscode, h.varianttype, h.variantbinary
                FROM unnest($1::bigint[]) AS v(variable_id)
                CROSS JOIN LATERAL (
                    SELECT sourcetimestamp, servertimestamp, statuscode, varianttype, variantbinary
                    FROM "{self._schema}".variables_history
                    WHERE variable_id = v.variable_id
                      AND sourcetimestamp >= $2
                    ORDER BY sourcetimestamp DESC
                    LIMIT 1
                ) h
            ''', variable_ids, since, timeout=timeout)
        return await conn.fetch(f'''
            SELECT v.variable_id, h.sourcetimestamp, h.servertimestamp,
                   h.statuscode, h.varianttype, h.variantbinary
            FROM unnest($1::bigint[]) AS v(variable_id)
            CROSS JOIN LATERAL (
                SELECT sourcetimestamp, servertimestamp, statuscode, varianttype, variantbinary
                FROM "{self._schema}".variables_history
                WHERE variable_id = v.variable_id
                ORDER BY sourcetimestamp DESC
                LIMIT 1
            ) h
        ''', variable_ids, timeout=timeout)

    async def _bounded_history_fallback(
        self,
        variable_ids: List[int],
        lookback: Optional[timedelta],
    ) -> Tuple[list, set]:
        """
        Фоллбэк read_last_values по истории, ограниченный по размеру пачки, времени пачки
        и общему бюджету. Первая же пачка, упёршаяся в таймаут, останавливает фоллбэк:
        следующие упрутся так же и сожгут бюджет.

        Returns:
            (найденные строки, множество просмотренных variable_id). Просмотренные и не
            найденные — те, у кого в окне истории нет; остальные не просмотрены.
        """
        await self._ensure_pool()
        since = None if lookback is None else datetime.now(timezone.utc) - lookback
        chunk_size = self._history_last_values_fallback_chunk_size
        deadline = time.monotonic() + self._history_last_values_fallback_budget_sec
        rows: list = []
        searched: set = set()
        stop_reason = None
        for i in range(0, len(variable_ids), chunk_size):
            batch = variable_ids[i:i + chunk_size]
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                stop_reason = "budget exhausted"
                break
            timeout = min(self._history_last_values_fallback_batch_timeout_sec, remaining)
            try:
                async with self._pool.acquire(timeout=timeout) as conn:
                    found = await self._fetch_last_from_history(conn, batch, since, timeout)
            except (asyncio.TimeoutError, asyncpg.exceptions.QueryCanceledError):
                self._cache_stats["last_values_fallback_timeouts"] += 1
                stop_reason = f"batch timed out after {timeout:.1f}s"
                break
            except Exception as e:
                stop_reason = f"batch failed: {e!r}"
                break
            rows.extend(found)
            searched.update(batch)

        unprocessed = len(variable_ids) - len(searched)
        if unprocessed:
            self._cache_stats["last_values_fallback_unprocessed"] += unprocessed
            self.logger.warning(
                "read_last_values: history fallback stopped (%s) after %d of %d variables "
                "(lookback=%s); the rest return None. Variables without a "
                "variables_last_value row should not exist: restart repairs them, "
                "backfill_last_values refines seeds; pass allow_history_fallback=False "
                "at bulk start",
                stop_reason, len(searched), len(variable_ids),
                lookback if lookback is not None else "full",
            )
        return rows, searched

    async def read_last_values(
        self,
        node_ids: List[ua.NodeId],
        history_lookback: Optional[timedelta] = _LOOKBACK_UNSET,
        *,
        allow_history_fallback: bool = True,
    ) -> dict:
        """
        Быстрое получение последних сохраненных значений для списка переменных.

        Args:
            node_ids: Список идентификаторов узлов OPC UA
            history_lookback: Ограничение фоллбэк-чтения из variables_history
                последними history_lookback времени. Позволяет TimescaleDB
                исключить старые чанки: без ограничения переменные, у которых
                нет данных вообще, заставляют пробегать индексы всех чанков.
                Не передан — history_last_values_lookback конструктора (7 суток);
                явный None — без ограничения (полная история).
            allow_history_fallback: Если False — только memory/variables_last_value,
                без LATERAL по hypertable. Нужен для bulk-restore при старте:
                фоллбэк по тысячам «пустых» переменных иначе упирается в
                db_query_timeout и рвёт пул соединений.

        Фоллбэк ограничен: пачки по history_last_values_fallback_chunk_size, таймаут на
        пачку и общий бюджет. При их исчерпании отдаётся собранное, а не просмотренные
        узлы получают None (счётчики last_values_fallback_timeouts/_unprocessed).
        Просмотренные, но не найденные в окне переменные получают строку-сид и
        отдаются как Null со статусом BadWaitingForInitialData.

        Returns:
            Словарь {node_id: DataValue} или {node_id: None} для отсутствующих
        """
        result = {}
        
        try:
            # Получаем variable_id для всех узлов
            variable_ids = []
            node_to_variable = {}
            
            for node_id in node_ids:
                node_data = self._datachanges_period.get(node_id)
                if node_data is None:
                    # Если mapping не найден, пробуем получить variable_id из кэша по node_id_str
                    node_id_str = self._format_node_id(node_id)
                    cached_vid = self._variable_metadata_cache.get(node_id_str)
                    if cached_vid is not None:
                        self._cache_stats["variable_metadata_hits"] += 1
                        variable_id = cached_vid
                    else:
                        self._cache_stats["variable_metadata_misses"] += 1
                        # Если в кэше нет, получаем variable_id из базы данных
                        variable_id = await self._fetchval(f'''
                            SELECT variable_id FROM "{self._schema}".variable_metadata
                            WHERE node_id = $1
                            LIMIT 1
                        ''', node_id_str)

                    if variable_id is not None:
                        # Обновляем кэш
                        self._variable_metadata_cache[node_id_str] = variable_id
                else:
                    # Проверяем формат данных
                    if len(node_data) == 3:
                        period, count, variable_id = node_data
                    elif len(node_data) == 4:
                        # Формат для событий: (period, count, source_db_id, event_ids)
                        result[node_id] = None
                        continue
                    else:
                        self.logger.warning(f"Unexpected data format for node {node_id}: {node_data}")
                        result[node_id] = None
                        continue
                
                if variable_id is not None:
                    variable_ids.append(variable_id)
                    node_to_variable[variable_id] = node_id
                else:
                    result[node_id] = None

            if not variable_ids:
                return result

            # Сначала пробуем получить значения из in-memory кэша
            remaining_variable_ids: List[int] = []
            if self._history_last_values_cache_enabled:
                for vid in variable_ids:
                    cached = self._last_values_cache.get(vid)
                    if cached is not None:
                        self._cache_stats["last_values_memory_hits"] += 1
                        node_id = node_to_variable[vid]
                        result[node_id] = cached
                    else:
                        self._cache_stats["last_values_memory_misses"] += 1
                        remaining_variable_ids.append(vid)
            else:
                remaining_variable_ids = list(variable_ids)

            if not remaining_variable_ids:
                return result

            # Получаем отсутствующие значения из таблицы кэша в БД батчем
            rows = await self._fetch(f'''
                SELECT variable_id, sourcetimestamp, servertimestamp, statuscode, varianttype, variantbinary
                FROM "{self._schema}".variables_last_value
                WHERE variable_id = ANY($1)
            ''', remaining_variable_ids)

            # Обрабатываем результаты из таблицы кэша
            cached_variable_ids = set()
            for row in rows:
                variable_id = row['variable_id']
                node_id = node_to_variable[variable_id]
                cached_variable_ids.add(variable_id)
                
                dv = ua.DataValue(
                    Value=variant_from_binary(Buffer(row['variantbinary'])),
                    StatusCode_=ua.StatusCode(decode_status(row['statuscode'])),
                    SourceTimestamp=row['sourcetimestamp'],
                    ServerTimestamp=row['servertimestamp']
                )
                result[node_id] = dv
                self._update_last_values_cache(variable_id, dv)
                self._cache_stats["last_values_table_hits"] += 1
            
            # Fallback для узлов, которых нет ни в памяти, ни в таблице кэша.
            # LATERAL top-1 на каждый variable_id: планировщик идёт по индексу
            # (variable_id, sourcetimestamp DESC) от новых чанков к старым и
            # останавливается на первом значении. DISTINCT ON ... ORDER BY на
            # hypertable с большим числом чанков деградирует до слияния индексов
            # всех чанков (секунды на вызов).
            missing_variable_ids = [vid for vid in remaining_variable_ids if vid not in cached_variable_ids]
            if missing_variable_ids and not allow_history_fallback:
                self._cache_stats["last_values_history_fallbacks_skipped"] = (
                    self._cache_stats.get("last_values_history_fallbacks_skipped", 0)
                    + len(missing_variable_ids)
                )
                missing_variable_ids = []
            searched_ids: set = set()
            fallback_rows: list = []
            if missing_variable_ids:
                fallback_rows, searched_ids = await self._bounded_history_fallback(
                    missing_variable_ids, self._effective_lookback(history_lookback)
                )

                if fallback_rows:
                    self._cache_stats["last_values_history_fallbacks"] += len(fallback_rows)
                    # Самозалечивание: найденное фоллбэком фиксируем в таблице-кэше
                    # variables_last_value, чтобы при следующих чтениях (и рестартах)
                    # фоллбэк по истории для этих переменных больше не требовался
                    try:
                        await self._execute(f'''
                            INSERT INTO "{self._schema}".variables_last_value
                            (variable_id, sourcetimestamp, servertimestamp, statuscode, varianttype, variantbinary)
                            SELECT * FROM unnest(
                                $1::bigint[], $2::timestamptz[], $3::timestamptz[],
                                $4::integer[], $5::integer[], $6::bytea[]
                            )
                            ON CONFLICT (variable_id) DO UPDATE
                                SET sourcetimestamp = EXCLUDED.sourcetimestamp,
                                    servertimestamp = EXCLUDED.servertimestamp,
                                    statuscode = EXCLUDED.statuscode,
                                    varianttype = EXCLUDED.varianttype,
                                    variantbinary = EXCLUDED.variantbinary,
                                    is_seed = FALSE,
                                    updated_at = NOW()
                                WHERE "{self._schema}".variables_last_value.is_seed
                                   OR "{self._schema}".variables_last_value.sourcetimestamp <= EXCLUDED.sourcetimestamp
                        ''',
                            [r['variable_id'] for r in fallback_rows],
                            [r['sourcetimestamp'] for r in fallback_rows],
                            [r['servertimestamp'] for r in fallback_rows],
                            # Значение переносится из variables_history как есть: оно уже
                            # закодировано (uapg.status_code), повторно кодировать нельзя.
                            [r['statuscode'] for r in fallback_rows],
                            [r['varianttype'] for r in fallback_rows],
                            [r['variantbinary'] for r in fallback_rows],
                        )
                    except Exception as e:
                        self.logger.debug(f"Failed to backfill variables_last_value from fallback: {e}")

                for row in fallback_rows:
                    variable_id = row['variable_id']
                    node_id = node_to_variable[variable_id]
                    dv = ua.DataValue(
                        Value=variant_from_binary(Buffer(row['variantbinary'])),
                        StatusCode_=ua.StatusCode(decode_status(row['statuscode'])),
                        SourceTimestamp=row['sourcetimestamp'],
                        ServerTimestamp=row['servertimestamp']
                    )
                    result[node_id] = dv
                    self._update_last_values_cache(variable_id, dv)
            
            # Просмотренные и не найденные в окне: закрываем дорогой путь строкой-сидом,
            # иначе следующий старт заплатит за них снова. Не просмотренные (таймаут,
            # бюджет) не трогаем: у них может быть история.
            found_ids = {r['variable_id'] for r in fallback_rows}
            unfound_ids = [vid for vid in searched_ids if vid not in found_ids]
            if unfound_ids:
                await self._seed_registered([node_to_variable[vid] for vid in unfound_ids])
                for vid in unfound_ids:
                    result[node_to_variable[vid]] = self._default_seed_datavalue()

            # Заполняем None для узлов, которых не удалось определить
            for node_id in node_ids:
                if node_id not in result:
                    result[node_id] = None
            
            return result
            
        except Exception as e:
            self.logger.error(f"Failed to read last values: {e}")
            # Возвращаем None для всех узлов при ошибке
            return {node_id: None for node_id in node_ids}

    def _resolve_variable_id_cached(self, node_id: ua.NodeId) -> Optional[int]:
        """variable_id из mapping историзации или кэша метаданных, без обращения к БД."""
        node_data = self._datachanges_period.get(node_id)
        if node_data is not None and len(node_data) == 3:
            return node_data[2]
        return self._variable_metadata_cache.get(self._format_node_id(node_id))

    async def seed_last_values(self, items: List[Tuple[ua.NodeId, ua.DataValue]]) -> int:
        """
        Гарантирует строку в variables_last_value для каждой переданной переменной:
        вставляет значение по умолчанию с is_seed=TRUE, НЕ трогая существующие
        строки (ON CONFLICT DO NOTHING). Вместе с backfill_last_values поддерживает
        инвариант «у каждой зарегистрированной переменной есть строка последнего
        значения», благодаря которому чтение последних значений никогда не
        обращается к таблице истории.

        Args:
            items: Пары (node_id, DataValue с текущим/дефолтным значением узла)

        Returns:
            Число вставленных строк-сидов.
        """
        now = datetime.now(timezone.utc)
        vids: List[int] = []
        source_ts: List[datetime] = []
        server_ts: List[datetime] = []
        statuscodes: List[int] = []
        varianttypes: List[int] = []
        binaries: List[bytes] = []
        seen: set = set()
        dv_by_vid: Dict[int, ua.DataValue] = {}
        for node_id, dv in items:
            variable_id = self._resolve_variable_id_cached(node_id)
            if variable_id is None or variable_id in seen:
                continue
            try:
                variant = getattr(dv, 'Value', None) if dv is not None else None
                if variant is None:
                    variant = ua.Variant(None)
                binary = variant_to_binary(variant)
            except Exception as e:
                self.logger.debug(f"seed_last_values: cannot serialize value for {node_id}: {e}")
                continue
            seen.add(variable_id)
            vids.append(variable_id)
            source_ts.append(getattr(dv, 'SourceTimestamp', None) or now)
            server_ts.append(getattr(dv, 'ServerTimestamp', None) or now)
            # Статуса нет — это не Good: status_from_datavalue подставит
            # BadWaitingForInitialData, а не фабрикует «значение достоверно».
            statuscodes.append(status_from_datavalue(dv))
            varianttypes.append(variant.VariantType.value)
            binaries.append(binary)
            dv_by_vid[variable_id] = dv

        if not vids:
            return 0

        rows = await self._fetch(f'''
            INSERT INTO "{self._schema}".variables_last_value
                (variable_id, sourcetimestamp, servertimestamp, statuscode, varianttype, variantbinary, is_seed)
            SELECT u.variable_id, u.sourcetimestamp, u.servertimestamp,
                   u.statuscode, u.varianttype, u.variantbinary, TRUE
            FROM unnest(
                $1::bigint[], $2::timestamptz[], $3::timestamptz[],
                $4::integer[], $5::integer[], $6::bytea[]
            ) AS u(variable_id, sourcetimestamp, servertimestamp, statuscode, varianttype, variantbinary)
            ON CONFLICT (variable_id) DO NOTHING
            RETURNING variable_id
        ''', vids, source_ts, server_ts, statuscodes, varianttypes, binaries)

        inserted = len(rows)
        self._cache_stats["last_values_seeded"] += inserted
        for row in rows:
            dv = dv_by_vid.get(row['variable_id'])
            if dv is not None:
                self._update_last_values_cache(row['variable_id'], dv)
        self.logger.info(
            "seed_last_values: %d of %d rows seeded (existing preserved)",
            inserted, len(vids),
        )
        return inserted

    async def backfill_last_values(
        self,
        *,
        chunk_size: int = 100,
        pause_sec: float = 0.5,
        query_timeout_sec: float = 120.0,
        history_lookback: Optional[timedelta] = _LOOKBACK_UNSET,
        on_chunk_restored: Optional[
            Callable[[List[Tuple[str, ua.DataValue]]], Union[Coroutine[Any, Any, Any], Any]]
        ] = None,
    ) -> dict:
        """
        Фоновая идемпотентная сверка variables_last_value с историей:
          - зарегистрированным переменным без строки добавляется последнее
            значение из истории (если оно есть);
          - строки-сиды (is_seed=TRUE) замещаются реальным последним значением
            из истории; сиды без истории помечаются сверенными (is_seed=FALSE) —
            но только если поиск шёл по всей истории. При ограниченном окне
            «нет в окне» не значит «нет в истории», такие сиды остаются сидами
            (stats["unresolved_in_window"]) и проверяются следующим запуском.

        LATERAL по hypertable выполняется только для кандидатов и (при заданном
        history_lookback) с time predicate для chunk exclusion. По умолчанию
        мелкие чанки (100), чтобы не упираться в db_query_timeout.

        Args:
            chunk_size: размер батча variable_id
            pause_sec: пауза между чанками (снижение нагрузки на пул)
            query_timeout_sec: таймаут acquire/SQL на чанк
            history_lookback: ограничить поиск в истории. Не передан —
                history_last_values_lookback конструктора (7 суток); явный None —
                вся история (дорого: каждая переменная без истории проходит индексы
                всех чанков hypertable)
            on_chunk_restored: async/sync callback со списком
                (node_id_str, DataValue) для применения в address space

        Returns:
            Статистика: candidates, restored_from_history, confirmed_defaults,
            unresolved_in_window, errors, restored_items (list[(node_id_str, DataValue)])
        """
        await self._ensure_pool()
        # Только строки-сиды: отсутствующие last_value должен создавать seed_last_values
        # при historize. Иначе orphan metadata без истории вечно гоняет LATERAL.
        rows = await self._fetch(f'''
            SELECT m.variable_id, m.node_id
            FROM "{self._schema}".variable_metadata m
            INNER JOIN "{self._schema}".variables_last_value lv ON lv.variable_id = m.variable_id
            WHERE lv.is_seed
            ORDER BY m.variable_id
        ''')
        candidate_ids = [r['variable_id'] for r in rows]
        node_id_by_vid = {r['variable_id']: r['node_id'] for r in rows}
        stats = {
            "candidates": len(candidate_ids),
            "restored_from_history": 0,
            "confirmed_defaults": 0,
            "unresolved_in_window": 0,
            "errors": 0,
            "restored_items": [],
        }
        if not candidate_ids:
            return stats
        history_lookback = self._effective_lookback(history_lookback)
        since = None
        if history_lookback is not None:
            since = datetime.now(timezone.utc) - history_lookback
        self.logger.info(
            "Backfill variables_last_value: %d candidates (chunk=%d, lookback=%s)",
            len(candidate_ids),
            max(1, int(chunk_size)),
            history_lookback if history_lookback is not None else "full",
        )

        chunk_size = max(1, int(chunk_size))
        for i in range(0, len(candidate_ids), chunk_size):
            chunk = candidate_ids[i:i + chunk_size]
            try:
                pool = self._pool

                async def _op(chunk_ids=chunk):
                    async with pool.acquire(timeout=query_timeout_sec) as conn:
                        found = await self._fetch_last_from_history(
                            conn, chunk_ids, since, query_timeout_sec
                        )
                        if found:
                            await conn.execute(f'''
                                INSERT INTO "{self._schema}".variables_last_value
                                    (variable_id, sourcetimestamp, servertimestamp, statuscode,
                                     varianttype, variantbinary)
                                SELECT * FROM unnest(
                                    $1::bigint[], $2::timestamptz[], $3::timestamptz[],
                                    $4::integer[], $5::integer[], $6::bytea[]
                                )
                                ON CONFLICT (variable_id) DO UPDATE
                                    SET sourcetimestamp = EXCLUDED.sourcetimestamp,
                                        servertimestamp = EXCLUDED.servertimestamp,
                                        statuscode = EXCLUDED.statuscode,
                                        varianttype = EXCLUDED.varianttype,
                                        variantbinary = EXCLUDED.variantbinary,
                                        is_seed = FALSE,
                                        updated_at = NOW()
                                    WHERE "{self._schema}".variables_last_value.is_seed
                                       OR "{self._schema}".variables_last_value.sourcetimestamp
                                          <= EXCLUDED.sourcetimestamp
                            ''',
                                [r['variable_id'] for r in found],
                                [r['sourcetimestamp'] for r in found],
                                [r['servertimestamp'] for r in found],
                                # Значение переносится из variables_history как есть: оно уже
                                # закодировано (uapg.status_code), повторно кодировать нельзя.
                                [r['statuscode'] for r in found],
                                [r['varianttype'] for r in found],
                                [r['variantbinary'] for r in found],
                                timeout=query_timeout_sec,
                            )
                        # Сверенными считаем только сиды, для которых просмотрена вся
                        # история. Найденные в окне уже сняты upsert-ом выше.
                        if since is None:
                            await conn.execute(f'''
                                UPDATE "{self._schema}".variables_last_value
                                SET is_seed = FALSE
                                WHERE variable_id = ANY($1) AND is_seed
                            ''', chunk_ids, timeout=query_timeout_sec)
                        return found

                found = await asyncio.wait_for(_op(), timeout=query_timeout_sec * 2)
                stats["restored_from_history"] += len(found)
                if since is None:
                    stats["confirmed_defaults"] += len(chunk) - len(found)
                else:
                    stats["unresolved_in_window"] += len(chunk) - len(found)

                chunk_items: List[Tuple[str, ua.DataValue]] = []
                for row in found:
                    node_id_str = node_id_by_vid.get(row['variable_id'])
                    if not node_id_str:
                        continue
                    try:
                        dv = ua.DataValue(
                            Value=variant_from_binary(Buffer(row['variantbinary'])),
                            StatusCode_=ua.StatusCode(decode_status(row['statuscode'])),
                            SourceTimestamp=row['sourcetimestamp'],
                            ServerTimestamp=row['servertimestamp'],
                        )
                    except Exception as e:
                        self.logger.debug(
                            "Backfill: cannot decode value for %s: %s", node_id_str, e
                        )
                        continue
                    self._update_last_values_cache(row['variable_id'], dv)
                    item = (node_id_str, dv)
                    chunk_items.append(item)
                    # Полный список — только без callback (иначе O(N) память на десятки тысяч)
                    if on_chunk_restored is None:
                        stats["restored_items"].append(item)

                if chunk_items and on_chunk_restored is not None:
                    try:
                        result = on_chunk_restored(chunk_items)
                        if asyncio.iscoroutine(result):
                            await result
                    except Exception as e:
                        self.logger.warning(
                            "Backfill on_chunk_restored failed (%d items): %r",
                            len(chunk_items), e,
                        )
            except Exception as e:
                stats["errors"] += 1
                self.logger.warning("Backfill chunk failed (%d ids): %r", len(chunk), e)
            if pause_sec > 0:
                await asyncio.sleep(pause_sec)

        # Не засорять лог полным списком DataValue
        log_stats = {
            k: v for k, v in stats.items() if k != "restored_items"
        }
        log_stats["restored_items_count"] = len(stats["restored_items"])
        self.logger.info("Backfill variables_last_value done: %s", log_stats)
        return stats

    async def close(self) -> None:
        """Останавливаем и монитор, иначе он заново откроет закрытый пул."""
        await self.stop()
