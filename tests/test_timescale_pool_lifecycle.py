"""Используем настоящий пул asyncpg, подменяя только создание TCP-соединения."""
import asyncio
from unittest.mock import AsyncMock, Mock

import asyncpg
import pytest

from uapg.history_timescale import HistoryTimescale


class StubConnection(asyncpg.Connection):
    def __init__(self):
        self._proxy = None
        self.closed = False

    def is_closed(self):
        return self.closed

    def terminate(self):
        self.closed = True
        if self._proxy is not None:
            self._proxy._holder._release_on_close()


async def test_partial_warmup_closes_early_and_late_connections():
    first, late = StubConnection(), StubConnection()
    release = asyncio.Event()
    late_started = asyncio.Event()
    calls = 0

    async def connect(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            return first
        if calls == 2:
            await late_started.wait()
            raise asyncpg.TooManyConnectionsError("no slots")
        late_started.set()
        await release.wait()
        return late

    history = HistoryTimescale(min_size=3, connect=connect, db_tcp_keepalive_idle_sec=0)
    with pytest.raises(asyncpg.TooManyConnectionsError):
        await history._ensure_pool()
    assert history._pool is None
    assert first.closed
    release.set()
    await asyncio.sleep(0)
    assert late.closed


async def test_cancelled_warmup_releases_connections():
    first = StubConnection()
    started = asyncio.Event()
    blocked = asyncio.Event()
    opened = False

    async def connect(*args, **kwargs):
        nonlocal opened
        if opened:
            started.set()
            await blocked.wait()
        opened = True
        return first

    history = HistoryTimescale(min_size=2, connect=connect, db_tcp_keepalive_idle_sec=0)
    task = asyncio.create_task(history._ensure_pool())
    await asyncio.wait_for(started.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert first.closed
    assert history._pool is None


async def test_stop_during_warmup_never_publishes_new_pool():
    connection = StubConnection()
    started = asyncio.Event()
    release = asyncio.Event()

    async def connect(*args, **kwargs):
        started.set()
        await release.wait()
        return connection

    history = HistoryTimescale(min_size=1, connect=connect, db_tcp_keepalive_idle_sec=0)
    opening = asyncio.create_task(history._ensure_pool())
    await asyncio.wait_for(started.wait(), 1)
    stopping = asyncio.create_task(history.stop())
    await asyncio.sleep(0)
    release.set()
    with pytest.raises(RuntimeError, match="stopping"):
        await opening
    await asyncio.wait_for(stopping, 1)
    assert history._pool is None
    assert connection.closed


async def test_connection_finishing_after_pool_closed_is_terminated():
    late = StubConnection()
    started = asyncio.Event()
    release = asyncio.Event()

    async def init(conn):
        started.set()
        await release.wait()

    history = HistoryTimescale(min_size=0, init=init, connect=AsyncMock(return_value=late))
    await history._ensure_pool()
    old = history._pool
    acquire = asyncio.ensure_future(old.acquire(timeout=2))
    await asyncio.wait_for(started.wait(), 1)
    await history.stop()
    release.set()
    with pytest.raises(asyncpg.InterfaceError, match="closed during connect"):
        await acquire
    assert late.closed
    assert old.get_size() == 0


async def test_queued_requests_cannot_reopen_retired_pool():
    first = StubConnection()
    connect = AsyncMock(return_value=first)
    history = HistoryTimescale(min_size=1, max_size=1, connect=connect, db_tcp_keepalive_idle_sec=0)
    await history._ensure_pool()
    pool = history._pool
    await pool.acquire()
    assert await history._is_pool_healthy() is None
    queued = asyncio.ensure_future(pool.acquire(timeout=2))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    pool.terminate()
    with pytest.raises(asyncpg.InterfaceError):
        await queued
    connect.assert_awaited_once()


async def test_slot_exhaustion_retries_on_same_pool():
    history = HistoryTimescale()
    pool = Mock(_closed=False, _closing=False)
    history._pool = pool
    acquired = AsyncMock()
    acquired.__aenter__.return_value.fetchval.return_value = 42
    pool.acquire.side_effect = [asyncpg.TooManyConnectionsError("no slots"), acquired]
    assert await history._fetchval("SELECT 42") == 42
    assert history._pool is pool
    pool.close.assert_not_called()


async def test_late_healthcheck_does_not_replace_responsive_pool():
    history = HistoryTimescale()
    history._pool = Mock(_closed=False, _closing=False)
    history._force_reconnect = AsyncMock()

    async def probe():
        if history._is_pool_healthy.await_count == 1:
            return False
        history._stop_event.set()
        return True

    history._is_pool_healthy = AsyncMock(side_effect=probe)
    await asyncio.wait_for(history._reconnect_monitor(), 1)
    assert history._is_pool_healthy.await_count == 2
    history._force_reconnect.assert_not_called()


async def test_type_check_is_shared_and_retried_after_failure():
    history = HistoryTimescale()
    history._execute = AsyncMock(side_effect=[OSError(), "UPDATE 1", "UPDATE 1"])
    with pytest.raises(OSError):
        await history._sync_variable_type(1, "Double")
    await asyncio.gather(*(history._sync_variable_type(1, "Double") for _ in range(50)))
    await history._sync_variable_type(1, "Float")
    assert [call.args[1] for call in history._execute.await_args_list] == ["Double", "Double", "Float"]


def test_postgresql_keepalives_respect_explicit_session_settings():
    history = HistoryTimescale(
        db_tcp_keepalive_idle_sec=12, db_tcp_keepalive_interval_sec=5,
        db_tcp_keepalive_count=2, db_tcp_user_timeout_sec=10,
        server_settings={"tcp_keepalives_idle": "7"},
    )
    settings = history._build_pool_params()["server_settings"]
    assert settings["tcp_keepalives_idle"] == "7"
    assert settings["tcp_keepalives_interval"] == "5"
    assert settings["tcp_keepalives_count"] == "2"
    assert settings["tcp_user_timeout"] == "10000"
    disabled = HistoryTimescale(db_tcp_keepalive_idle_sec=0)
    assert not any(key.startswith("tcp_") for key in disabled._build_pool_params()["server_settings"])
