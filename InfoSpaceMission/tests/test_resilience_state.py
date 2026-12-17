"""Падіння застосунку, збій Elasticsearch, старт без воркера, резервні копії — без Docker."""
import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from adapters.outbound.backup_file import BackupError, check_backup, read_backup, write_backup
from adapters.outbound.fake_generator import FakeGeneratorAdapter
from adapters.outbound.in_memory_mission_repository import (
    InMemoryMissionRepository, InMemoryMissionSearch, InMemoryRecommendationCache, InMemorySearchCache,
)
from adapters.outbound.state_files import FileBufferJournal, FileSearchBacklog
from application.data_admin_service import DataAdminService
from application.mission_services import MissionCommandService
from application.search_sync import SearchSync
from application.write_ledger import WriteLedger
from domain.mission_dtos import (
    GeneratorSettingsDTO, GeneratorSettingsPatch, MissionCreateRequest, MissionDTO, MissionFilter,
)
from tools.backup import create, restore


def _m(name="X", body="mars"):
    return MissionDTO(id=str(uuid.uuid4()), name=name, type="ROVER", status="ACTIVE", agency_id="NASA",
                      celestial_body_id=body, launch_year=2000, report="The rover landed.")


class DownRepo(InMemoryMissionRepository):
    down = False

    async def insert_bulk(self, missions, idempotent=False):
        if self.down:
            raise ConnectionError("воркер недоступний")
        return await super().insert_bulk(missions, idempotent)


class DownSearch(InMemoryMissionSearch):
    down = False

    def _check(self):
        if self.down:
            raise ConnectionError("Elasticsearch недоступний")

    async def index_many(self, missions):
        self._check()
        await super().index_many(missions)

    async def update_status(self, ids, status):
        self._check()
        await super().update_status(ids, status)

    async def update_status_by_filter(self, flt, status):
        self._check()
        await super().update_status_by_filter(flt, status)

    async def delete_ids(self, ids):
        self._check()
        await super().delete_ids(ids)

    async def delete_by_filter(self, flt):
        self._check()
        return await super().delete_by_filter(flt)


# ---------- Буфер генератора на диску ----------
def _generator(repo, directory, rate=0):
    ledger = WriteLedger()
    gen = FakeGeneratorAdapter(
        MissionCommandService(repo, InMemoryMissionSearch(), ledger),
        GeneratorSettingsDTO(docs_per_second=rate, batch_size=100, writers=2, index_search=False),
        retry_max_s=0.05, journal=FileBufferJournal(str(directory)))
    gen.TICK = 0.02
    return gen, ledger


async def _drain(gen):
    for _ in range(100):
        await asyncio.sleep(0.02)
        if gen.pending == 0:
            return
    raise AssertionError("буфер не спорожнів")


def test_buffer_survives_application_crash(tmp_path):
    async def scenario():
        repo = DownRepo()
        repo.down = True
        gen, _ = _generator(repo, tmp_path, rate=3000)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.3)
        task.cancel()                       # «падіння»: БД лежить, буфер повний
        await asyncio.gather(task, return_exceptions=True)
        lost = gen.generated
        assert lost > 100 and await repo.count() == 0

        repo.down = False
        again, ledger = _generator(repo, tmp_path)
        events = []
        again.on_event = lambda level, msg: events.append(msg)
        task = asyncio.create_task(again.run())
        await asyncio.sleep(0.05)
        await _drain(again)
        task.cancel()
        assert await repo.count() == lost == again.generated == again.inserted == ledger.total()
        assert str(lost) in events[0]
        assert list(tmp_path.glob("*.jsonl")) == []     # записане з диска прибрано

    asyncio.run(scenario())


def test_batch_committed_before_crash_is_not_counted_twice(tmp_path):
    async def scenario():
        repo, rows = DownRepo(), [_m() for _ in range(10)]
        journal = FileBufferJournal(str(tmp_path))
        journal.append(journal.new_key(), rows)
        await repo.insert_bulk(rows)        # закомічено, але застосунок упав до видалення файлу
        gen, ledger = _generator(repo, tmp_path)
        ledger.rebase(10)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.05)
        await _drain(gen)
        task.cancel()
        assert await repo.count() == 10 == ledger.total()

    asyncio.run(scenario())


def test_journal_skips_torn_line_and_continues_numbering(tmp_path):
    journal, rows = FileBufferJournal(str(tmp_path)), [_m("A"), _m("Б")]
    key = journal.new_key()
    journal.append(key, rows)
    with open(tmp_path / f"{key}.jsonl", "ab") as f:
        f.write('{"id": "обірв'.encode()[:-1])
    reopened = FileBufferJournal(str(tmp_path))
    assert reopened.load() == [(key, rows)]
    assert reopened.new_key() > key


def test_generator_keeps_working_when_disk_is_full(tmp_path):
    async def scenario():
        repo = DownRepo()
        gen, _ = _generator(repo, tmp_path, rate=2000)

        def no_space(key, rows):
            raise OSError("No space left on device")
        gen._journal.append = no_space
        events = []
        gen.on_event = lambda level, msg: events.append(level)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.2)
        gen.update(GeneratorSettingsPatch(docs_per_second=0))
        await _drain(gen)
        task.cancel()
        assert await repo.count() == gen.generated > 0
        assert events == ["warn"]           # одне попередження, а не тисячі

    asyncio.run(scenario())


# ---------- Доіндексація після збою Elasticsearch ----------
def _system(tmp_path, **kw):
    repo, search = InMemoryMissionRepository(), DownSearch()
    sync = SearchSync(repo, search, FileSearchBacklog(str(tmp_path / "backlog.txt")), **kw)
    ledger = WriteLedger()
    cmd = MissionCommandService(repo, search, ledger, sync)
    admin = DataAdminService(repo, search, InMemorySearchCache(), InMemoryRecommendationCache(), ledger, sync=sync)
    return repo, search, sync, cmd, admin


def _req(name):
    return MissionCreateRequest(**_m(name).model_dump(exclude={"id"}))


def _same(repo, search):
    return {m.id: m for m in repo.all()} == search._items


def test_index_catches_up_on_inserts_updates_and_deletes(tmp_path):
    async def scenario():
        repo, search, sync, cmd, admin = _system(tmp_path)
        old = await cmd.create_missions([_req("A"), _req("B"), _req("C")])
        search.down = True
        await cmd.create_mission(_req("D"))
        await cmd.update_status([old[0].id], "FAILED")
        await cmd.delete_ids([old[1].id])
        await admin.delete_one(old[2].id)
        assert not _same(repo, search) and sync.status().pending == 4

        with pytest.raises(ConnectionError):
            await sync.step()
        assert sync.status().pending == 4
        # черга переживає перезапуск застосунку
        sync = SearchSync(repo, search, FileSearchBacklog(str(tmp_path / "backlog.txt")))
        assert sync.status().pending == 4
        search.down = False
        await sync.step()
        assert _same(repo, search) and sync.status().pending == 0
        assert FileSearchBacklog(str(tmp_path / "backlog.txt")).load() == ([], False)

    asyncio.run(scenario())


@pytest.mark.parametrize("change", ["update", "delete", "overflow"])
def test_unknown_or_too_many_ids_cause_full_rebuild(tmp_path, change):
    async def scenario():
        repo, search, sync, cmd, admin = _system(tmp_path, max_ids=2)
        await cmd.create_missions([_req("A"), _req("B")])
        search.down = True
        if change == "update":
            await cmd.update_status_by_filter(MissionFilter(body="mars"), "FAILED")
        elif change == "delete":
            await admin.delete_by_filter(MissionFilter(body="mars"))
        else:
            await cmd.create_missions([_req(n) for n in "CDE"])
        assert sync.status().full
        assert SearchSync(repo, search, FileSearchBacklog(str(tmp_path / "backlog.txt"))).status().full
        search.down = False
        await sync.step()
        assert _same(repo, search) and not sync.status().full

    asyncio.run(scenario())


def test_row_changed_during_sync_is_not_left_stale(tmp_path):
    async def scenario():
        repo, search, sync, cmd, _ = _system(tmp_path)
        search.down = True
        m = await cmd.create_mission(_req("A"))
        search.down = False
        index_many, calls = search.index_many, []

        async def slow(missions):           # поки старий стан іде в індекс, рядок видаляють
            calls.append(1)
            if len(calls) == 1:
                await repo.delete_ids([m.id])
            await index_many(missions)
        search.index_many = slow
        await sync.step()
        assert await search.count() == 0

    asyncio.run(scenario())


def test_empty_index_is_filled_on_start(tmp_path):
    async def scenario():
        repo, search, sync, _, _ = _system(tmp_path)
        await repo.save_many([_m(), _m()])
        await sync.step()
        assert _same(repo, search)

    asyncio.run(scenario())


# ---------- Резервні копії ----------
def _rows(n):
    start = datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=timezone.utc)
    return [dict(_m(f"Місія {i}").model_dump(), id=f"id-{i:04d}", created_at=start + timedelta(seconds=i))
            for i in range(n)]


class MemoryRows:
    def __init__(self, rows=()):
        self.rows = {r["id"]: r for r in rows}

    async def prepare(self): ...

    async def count(self):
        return len(self.rows)

    async def read_batches(self, size):
        items = list(self.rows.values())
        for i in range(0, len(items), size):
            yield items[i:i + size]

    async def write_rows(self, rows):
        for r in rows:
            self.rows.setdefault(r["id"], r)


def test_backup_restores_lost_rows(tmp_path):
    async def scenario():
        src = MemoryRows(_rows(2500))
        path = await create(src, tmp_path, keep=0)
        dst = MemoryRows(_rows(2500)[:5])       # решту втрачено
        await restore(dst, path)
        assert dst.rows == src.rows

    asyncio.run(scenario())


def test_truncated_backup_is_rejected_before_touching_db(tmp_path):
    async def scenario():
        path = await create(MemoryRows(_rows(500)), tmp_path, keep=0)
        path.write_bytes(path.read_bytes()[:-200])
        dst = MemoryRows()
        with pytest.raises(BackupError):
            await restore(dst, path)
        assert dst.rows == {}

    asyncio.run(scenario())


def test_empty_database_does_not_produce_backup(tmp_path):
    with pytest.raises(BackupError):
        asyncio.run(write_backup(tmp_path / "missions-x.jsonl.gz", MemoryRows().read_batches(10)))
    assert list(tmp_path.iterdir()) == []


def test_keep_removes_only_oldest_backups(tmp_path):
    for d in ("20250101-000000", "20250102-000000"):
        (tmp_path / f"missions-{d}.jsonl.gz").write_bytes(b"")
    (tmp_path / "notes.txt").write_text("чуже")
    path = asyncio.run(create(MemoryRows(_rows(3)), tmp_path, keep=2))
    assert {p.name for p in tmp_path.iterdir()} == {"notes.txt", "missions-20250102-000000.jsonl.gz", path.name}
    assert check_backup(path) == 3 and [len(b) for b in read_backup(path, 2)] == [2, 1]


# ---------- Потрібні встановлені залежності (у контейнері app вони є) ----------
def test_backup_roundtrip_on_sqlite(tmp_path, monkeypatch):
    pytest.importorskip("aiosqlite")
    pytest.importorskip("asyncpg")
    from adapters.outbound.sql_row_store import SqlRowStore
    from tools.backup import main

    async def with_store(name, fn):
        store = SqlRowStore(f"sqlite+aiosqlite:///{tmp_path}/{name}.db")
        try:
            return await fn(store)
        finally:
            await store.close()

    async def fill(store):
        await store.prepare()
        await store.write_rows(_rows(25))
        assert len(await store.find_by_ids(["id-0001", "id-0002", "missing"])) == 2
        assert len(await store.fetch_rows(["id-0001", "missing"])) == 1

    async def read(store):
        return [r async for b in store.read_batches(10) for r in b]

    asyncio.run(with_store("a", fill))
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path}/a.db")
    assert main(["--dir", str(tmp_path / "b"), "create"]) == 0
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path}/b.db")
    assert main(["--dir", str(tmp_path / "b"), "restore"]) == 0
    assert main(["--dir", str(tmp_path / "b"), "restore"]) == 0      # повтор нічого не дублює
    assert asyncio.run(with_store("b", read)) == _rows(25)


@pytest.mark.parametrize("version,ok", [("PostgreSQL 15.2-YB-2.25.1.0-b0 on x86_64-pc-linux-gnu", True),
                                        ("PostgreSQL 16.2", False)])
def test_setup_cluster_checks_yugabyte(monkeypatch, version, ok):
    """Старт перевіряє, що відповідає саме YugabyteDB, а не звичайний PostgreSQL."""
    pytest.importorskip("asyncpg")
    from adapters.outbound.yb_cluster import YbConn, setup_cluster

    class Conn:
        async def fetchval(self, sql, *args):
            return version if "version()" in sql else 3

        async def close(self): ...

    async def connect_any(self, timeout=5):
        return Conn()

    monkeypatch.setattr(YbConn, "connect_any", connect_any)
    info = YbConn.from_sqlalchemy_url("postgresql+asyncpg://space:space@yb-1:5433/space",
                                      "yb-1:5433,yb-2:5433,yb-3:5433")
    assert len(info.nodes) == 3
    start = setup_cluster(info)
    if ok:
        assert asyncio.run(start) is True
    else:
        with pytest.raises(RuntimeError):
            asyncio.run(start)


def test_api_sync_endpoints_and_start_with_spool(tmp_path):
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient
    from app import create_app
    with TestClient(create_app(run_generator=False, spool_dir=str(tmp_path))) as c:
        assert c.get("/api/search/sync").json()["pending"] == 0
        assert c.post("/api/search/reindex").json()["full"] is True
        assert c.get("/api/missions").json()["total"] == 11


def test_app_starts_when_rows_cannot_be_counted(monkeypatch):
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient
    from app import create_app

    async def broken(self, flt=None):
        raise ConnectionError("воркер недоступний")
    monkeypatch.setattr(InMemoryMissionRepository, "count", broken)
    with TestClient(create_app(run_generator=False)) as c:
        assert c.get("/api/stats").status_code == 200
        assert c.get("/api/missions").status_code == 503
