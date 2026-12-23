"""Локальная очередь с подтверждением после транзакции PostgreSQL."""
from __future__ import annotations

import asyncio
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


class HistorySpool:
    """Один файл, писатель и читатель на поток истории. SQLite работает вне event loop."""

    def __init__(self, path: Path, max_pending: int):
        self.path = path
        self.size = 0
        self.ready = asyncio.Event()
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="history-spool")
        self._db: sqlite3.Connection | None = None
        self._slots = asyncio.Semaphore(max_pending or 10000)
        self._pending: list[tuple[str, asyncio.Future, asyncio.Future | None]] = []
        self._waiters: dict[int, asyncio.Future] = {}
        self._writer: asyncio.Task | None = None
        self._ack: asyncio.Task | None = None
        self._closed = False

    async def _run(self, fn, *args):
        return await asyncio.get_running_loop().run_in_executor(self._executor, fn, *args)

    def _open(self) -> int:
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, timeout=1)
        try:
            # Не позволяем второму процессу параллельно разбирать тот же журнал.
            db.execute("PRAGMA locking_mode=EXCLUSIVE")
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("CREATE TABLE IF NOT EXISTS pending (seq INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT NOT NULL)")
            size = db.execute("SELECT COUNT(*) FROM pending").fetchone()[0]
        except BaseException:
            db.close()
            raise
        self._db = db
        return size

    async def open(self):
        self.size = await self._run(self._open)
        if self.size:
            self.ready.set()

    def _insert(self, payloads):
        db = self._db
        with db:
            db.executemany("INSERT INTO pending(payload) VALUES (?)", ((p,) for p in payloads))
            return db.execute("SELECT last_insert_rowid()").fetchone()[0]

    async def _persist(self):
        # Объединяем параллельные поступления в одну локальную транзакцию.
        while self._pending:
            entries, self._pending = self._pending, []
            try:
                last = await self._run(self._insert, [row[0] for row in entries])
            except Exception as exc:
                for _, saved, _ in entries:
                    if not saved.done():
                        saved.set_exception(exc)
            else:
                self.size += len(entries)
                for seq, (_, saved, flushed) in enumerate(entries, last - len(entries) + 1):
                    if flushed is not None and not saved.cancelled():
                        self._waiters[seq] = flushed
                    if not saved.done():
                        saved.set_result(None)
                self.ready.set()
            finally:
                for _ in entries:
                    self._slots.release()

    async def append(self, payload: str, sync: bool) -> asyncio.Future | None:
        # Ограничиваем только число ожидающих диска. Размер архива на диске
        # не зависит от лимита очереди в памяти.
        await self._slots.acquire()
        if self._closed:
            self._slots.release()
            raise RuntimeError("History spool is closed")
        loop = asyncio.get_running_loop()
        saved = loop.create_future()
        flushed = loop.create_future() if sync else None
        self._pending.append((payload, saved, flushed))
        if self._writer is None or self._writer.done():
            self._writer = asyncio.create_task(self._persist())
        await saved
        return flushed

    def _select(self, limit):
        return self._db.execute("SELECT seq, payload FROM pending ORDER BY seq LIMIT ?", (limit,)).fetchall()

    async def peek(self, limit: int):
        if self._ack is not None:
            await asyncio.shield(self._ack)
        return await self._run(self._select, min(limit, self.size))

    def _delete(self, last):
        with self._db:
            return self._db.execute("DELETE FROM pending WHERE seq <= ?", (last,)).rowcount

    async def acknowledge(self, rows):
        # Отмена воркера между DELETE и обновлением счётчиков не должна
        # оставлять синхронного клиента в ожидании уже записанного пакета.
        self._ack = asyncio.create_task(self._acknowledge(rows))
        await asyncio.shield(self._ack)

    async def _acknowledge(self, rows):
        try:
            deleted = await self._run(self._delete, rows[-1][0])
        finally:
            self._ack = None
        self.size -= deleted
        for seq, _ in rows:
            flushed = self._waiters.pop(seq, None)
            if flushed is not None and not flushed.done():
                flushed.set_result(None)
        if not self.size:
            self.ready.clear()

    def _close(self):
        if self._db is not None:
            self._db.close()
            self._db = None

    async def close(self):
        self._closed = True
        if self._writer is not None:
            await self._writer
        if self._ack is not None:
            await self._ack
        await self._run(self._close)
        self._executor.shutdown(wait=False)
        for waiter in self._waiters.values():
            if not waiter.done():
                waiter.set_exception(RuntimeError("PostgreSQL write deferred until next start"))
        self._waiters.clear()
