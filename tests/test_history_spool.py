import asyncio
import logging
import sqlite3
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from asyncua import ua

from uapg.history_spool import HistorySpool
from uapg.history_timescale import HistoryTimescale, HistoryWriteBuffer
from uapg.history_timescale_v2 import HistoryTimescaleV2


async def wait_for(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(.01)


async def buffer(path, flush):
    spool = HistorySpool(path, max_pending=3)
    await spool.open()
    result = HistoryWriteBuffer(
        "test", logging.getLogger("test"), 5, .025, 3, "async", flush,
        spool=spool, flush_timeout_sec=.2,
    )
    result.start()
    return result


async def test_offline_restart_more_writes_than_memory_slots(tmp_path):
    path = tmp_path / "test.sqlite3"
    failed = AsyncMock(side_effect=ConnectionError("offline"))
    queue = await buffer(path, failed)
    records = [str(n) for n in range(120)]
    try:
        await asyncio.gather(*(queue.enqueue(row) for row in records))
        await wait_for(lambda: failed.await_count)
        stats = queue.get_stats()
        assert stats["queue_size"] == len(records)
        assert not stats["dropped_total"] and not stats["flush_dropped_items_total"]
    finally:
        await queue.stop()

    written = []

    async def flush(rows):
        written.extend(rows)

    queue = await buffer(path, flush)
    try:
        await asyncio.wait_for(queue.enqueue("new", sync=True), 5)
        assert written == [*records, "new"]
        assert queue.get_stats()["queue_size"] == 0
    finally:
        await queue.stop()


async def test_sync_waits_through_timeout_and_retry_without_new_input(tmp_path):
    calls = []

    async def flush(rows):
        calls.append(rows)
        if len(calls) == 1:
            await asyncio.Event().wait()

    queue = await buffer(tmp_path / "test.sqlite3", flush)
    try:
        sending = asyncio.create_task(queue.enqueue("one", sync=True))
        await wait_for(lambda: queue.get_stats()["flush_timeouts_total"] == 1)
        assert not sending.done()
        await asyncio.wait_for(sending, 4)
        assert calls == [["one"], ["one"]]
        assert queue.get_stats()["flushed_items_total"] == 1
        assert queue.get_stats()["flush_dropped_items_total"] == 0
    finally:
        await queue.stop()


async def test_disk_failure_is_visible_to_producer(tmp_path):
    queue = await buffer(tmp_path / "test.sqlite3", AsyncMock())
    try:
        def fail(_):
            raise sqlite3.OperationalError("disk full")
        queue._spool._insert = fail
        with pytest.raises(sqlite3.OperationalError, match="disk full"):
            await queue.enqueue("one")
        stats = queue.get_stats()
        assert stats["enqueued_total"] == 0 and stats["spool_errors_total"] == 1
    finally:
        await queue.stop()


async def test_loss_of_commit_response_replays_entire_batch_before_later_writes(tmp_path):
    seen = []
    committed = {}
    first = asyncio.Event()

    async def flush(rows):
        seen.append(rows)
        for row in rows:
            committed.setdefault(row, True)
        if not first.is_set():
            first.set()
            raise ConnectionResetError("lost commit response")

    queue = await buffer(tmp_path / "test.sqlite3", flush)
    try:
        await queue.enqueue("first")
        await asyncio.wait_for(first.wait(), 2)
        await asyncio.wait_for(queue.enqueue("second", sync=True), 5)
        assert seen == [["first"], ["first", "second"]]
        assert list(committed) == ["first", "second"]
        assert queue.get_stats()["queue_size"] == 0
    finally:
        await queue.stop()


async def test_restarting_worker_mid_write_keeps_disk_record(tmp_path):
    entered = asyncio.Event()
    attempts = []

    async def flush(rows):
        attempts.append(rows)
        if len(attempts) == 1:
            entered.set()
            await asyncio.Event().wait()

    queue = await buffer(tmp_path / "test.sqlite3", flush)
    try:
        sender = asyncio.create_task(queue.enqueue("record", sync=True))
        await asyncio.wait_for(entered.wait(), 2)
        queue._task.cancel()
        await asyncio.wait_for(sender, 4)
        assert attempts == [["record"], ["record"]]
        assert queue.get_stats()["worker_restarts_total"] == 1
        assert queue.get_stats()["queue_size"] == 0
    finally:
        await queue.stop()


@pytest.mark.parametrize("backend", [HistoryTimescale, HistoryTimescaleV2])
@pytest.mark.parametrize("batch", [True, False])
async def test_first_unknown_metadata_offline_replays_original_payloads(tmp_path, backend, batch):
    opts = dict(history_spool_dir=tmp_path, history_write_batch_enabled=batch,
                history_write_max_batch_interval_sec=.02)
    h = backend(**opts)
    h._fetchval = AsyncMock(side_effect=ConnectionError("offline"))
    node, source, kind = (ua.NodeId(s, 2) for s in ("sample", "source", "type"))
    stamp = datetime(2026, 12, 1, 0, 0, 0, 123456, tzinfo=timezone.utc)
    values = [
        ua.DataValue(Value=ua.Variant(28.0, ua.VariantType.Float),
                     StatusCode_=ua.StatusCode(ua.StatusCodes.UncertainLastUsableValue),
                     SourceTimestamp=stamp + timedelta(seconds=i),
                     ServerTimestamp=stamp + timedelta(seconds=i+5)) for i in range(2)
    ]
    event = SimpleNamespace(SourceNode=source, EventType=kind, Time=stamp,
                            get_event_props_as_fields_dict=lambda: {"text": ua.Variant("Простой")})
    await h._start_write_buffers()
    try:
        for value in values:
            await h.save_node_value(node, value)
        await h.save_event(event)
        assert h._value_write_buffer.get_stats()["queue_size"] == 2
        assert h._event_write_buffer.get_stats()["queue_size"] == 1
    finally:
        await h.stop()

    h = backend(**opts)
    h._variable_metadata_cache[h._format_node_id(node)] = 100
    h._event_source_cache[h._format_node_id(source)] = 200
    h._event_type_cache[h._format_node_id(kind)] = 300
    h._sync_variable_type = AsyncMock()
    h._flush_variable_batch = AsyncMock()
    h._flush_event_batch = AsyncMock()
    await h._start_write_buffers()
    try:
        await wait_for(lambda: not (h._value_write_buffer.get_stats()["queue_size"]
                                    or h._event_write_buffer.get_stats()["queue_size"]))
        items = [item for call in h._flush_variable_batch.await_args_list for item in call.args[0]]
        assert [item.datavalue for item in items] == values
        assert [item.variable_id for item in items] == [100, 100]
        saved, = h._flush_event_batch.await_args.args[0]
        assert (saved.source_db_id, saved.event_type_id, saved.event_timestamp) == (200, 300, stamp)
        assert "base64:" in saved.event_data_json
    finally:
        await h.stop()


def test_replayed_older_value_cannot_roll_back_local_cache():
    history = HistoryTimescale()
    old = ua.DataValue(Value=ua.Variant(1), SourceTimestamp=datetime(2026, 1, 1))
    new = ua.DataValue(Value=ua.Variant(2), SourceTimestamp=datetime(2026, 1, 2, tzinfo=timezone.utc))
    history._update_last_values_cache(1, history._default_seed_datavalue())
    history._update_last_values_cache(1, new)
    history._update_last_values_cache(1, old)
    assert history._last_values_cache[1] == new
