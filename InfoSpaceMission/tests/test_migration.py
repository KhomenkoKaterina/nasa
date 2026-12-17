"""Перенесення в іншу БД: логіка — на сховищі в пам'яті, SQL-адаптер і команда — на SQLite."""
import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from application.migration_service import MigrationService, TargetNotEmptyError
from application.mission_ports import RowStorePort

T0 = datetime(2026, 1, 1, 12, 30, 15, 123456, tzinfo=timezone.utc)


def _rows(n):
    return [dict(id=f"id-{i:04d}", name=f"Місія {i}", type="ROVER", status="ACTIVE", agency_id="NASA",
                 celestial_body_id="mars", launch_year=2000 + i % 20, description="опис", report="landed",
                 created_at=T0 + timedelta(seconds=i)) for i in range(n)]


class MemoryStore(RowStorePort):
    def __init__(self, rows=(), fail_after=None):
        self.rows = {r["id"]: dict(r) for r in rows}
        self.fail_after = fail_after   # «обрив зв'язку» після N записаних пачок

    async def prepare(self): ...

    async def count(self):
        return len(self.rows)

    async def read_batches(self, batch_size):
        items = [self.rows[k] for k in sorted(self.rows)]
        for i in range(0, len(items), batch_size):
            yield items[i:i + batch_size]

    async def write_rows(self, rows):
        if self.fail_after == 0:
            raise ConnectionError("обрив")
        if self.fail_after is not None:
            self.fail_after -= 1
        for r in rows:
            self.rows.setdefault(r["id"], dict(r))

    async def fetch_rows(self, ids):
        return [self.rows[i] for i in ids if i in self.rows]


def test_copies_everything_and_verifies():
    async def scenario():
        src, dst = MemoryStore(_rows(25)), MemoryStore()
        service = MigrationService(src, dst)
        assert await service.copy(batch_size=10) == 25
        rep = await service.verify(batch_size=10)
        assert rep.ok and rep.source_rows == rep.target_rows == 25
        assert dst.rows == src.rows
    asyncio.run(scenario())


def test_refuses_non_empty_target():
    async def scenario():
        dst = MemoryStore(_rows(1))
        with pytest.raises(TargetNotEmptyError):
            await MigrationService(MemoryStore(_rows(5)), dst).copy()
        assert len(dst.rows) == 1
    asyncio.run(scenario())


def test_resume_after_connection_loss():
    async def scenario():
        src, dst = MemoryStore(_rows(25)), MemoryStore(fail_after=1)
        service = MigrationService(src, dst)
        with pytest.raises(ConnectionError):
            await service.copy(batch_size=10)
        assert len(dst.rows) == 10
        dst.fail_after = None
        await service.copy(batch_size=10, resume=True)
        assert (await service.verify()).ok
    asyncio.run(scenario())


def test_verify_finds_missing_different_and_extra():
    async def scenario():
        src, dst = MemoryStore(_rows(10)), MemoryStore(_rows(10))
        del dst.rows["id-0001"]
        dst.rows["id-0002"]["status"] = "FAILED"
        dst.rows["extra"] = dict(_rows(1)[0], id="extra")
        rep = await MigrationService(src, dst).verify(batch_size=3)
        assert (rep.missing, rep.different, rep.extra, rep.ok) == (1, 1, 1, False)
        assert rep.examples == ["id-0001", "id-0002"]
    asyncio.run(scenario())


def test_cli_moves_between_sqlite_databases(tmp_path, capsys):
    pytest.importorskip("sqlalchemy")
    pytest.importorskip("aiosqlite")
    pytest.importorskip("asyncpg")
    from adapters.outbound.sql_row_store import SqlRowStore
    from tools.migrate import main

    src, dst = f"sqlite:///{tmp_path}/a.db", f"sqlite:///{tmp_path}/b.db"

    async def fill():
        store = SqlRowStore(src.replace("sqlite:", "sqlite+aiosqlite:"))
        await store.prepare()
        await store.write_rows(_rows(25))
        await store.close()

    async def read():
        store = SqlRowStore(dst.replace("sqlite:", "sqlite+aiosqlite:"))
        rows = [r async for batch in store.read_batches(10) for r in batch]
        await store.close()
        return rows

    asyncio.run(fill())
    args = ["--source", src, "--target", dst, "--batch-size", "10"]
    assert main(args) == 0
    assert asyncio.run(read()) == _rows(25)        # усі поля, разом із created_at
    assert main(args) == 1                         # ціль уже не порожня
    assert main(args + ["--resume"]) == 0          # повтор не створює дублікатів
    assert main(args + ["--verify-only"]) == 0
    assert "OK" in capsys.readouterr().out


def test_url_parsing():
    pytest.importorskip("sqlalchemy")
    pytest.importorskip("asyncpg")
    from adapters.outbound.sql_row_store import parse_url
    url = parse_url("postgresql://space:secret@host/space")
    assert url.drivername == "postgresql+asyncpg"
    assert "secret" not in url.render_as_string()
    with pytest.raises(ValueError):
        parse_url("mongodb://host/space")
