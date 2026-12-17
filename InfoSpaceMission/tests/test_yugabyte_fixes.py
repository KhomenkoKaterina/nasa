"""Регресії: те, що ламалося саме на справжній YugabyteDB і не ловилося іншими тестами."""
import asyncio

from adapters.outbound.fake_generator import FakeGeneratorAdapter, _Batch
from adapters.outbound.yb_sharding_adapter import _hash_bounds
from application.mission_ports import PartialWriteError
from application.mission_services import BatchTiming


def test_hash_bounds_accept_empty_bytea():
    assert _hash_bounds(b"", b"\x55\x55") == (0, 0x5555)
    assert _hash_bounds(b"\xaa\xaa", b"") == (0xAAAA, 65536)


def test_partial_write_retries_only_failed_rows():
    calls = []

    class Commands:
        es_failures = 0

        async def ingest(self, rows, **kwargs):
            calls.append([r.id for r in rows])
            if len(calls) == 1:
                raise PartialWriteError(len(rows) - 2, rows[-2:], OSError("вузол недоступний"))
            return BatchTiming(1.0, None)

    async def run():
        gen = FakeGeneratorAdapter(Commands(), retry_max_s=0.01)
        gen._ensure_events()
        batch = _Batch(gen._random_rows(5))
        ids = [r.id for r in batch.rows]
        gen._in_flight_rows = 5
        await gen._write_until_success(0, batch)
        assert calls == [ids, ids[-2:]]
        assert gen.inserted == 5
        assert gen._in_flight_rows == len(batch.rows)   # решту відніме _writer

    asyncio.run(run())
