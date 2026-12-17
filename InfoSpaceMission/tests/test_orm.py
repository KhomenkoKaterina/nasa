"""ORM: моделі, довідники та зв'язки. SQL-частина — на SQLite, ті самі моделі, що й у PostgreSQL."""
import asyncio
import uuid

import pytest

from adapters.outbound.in_memory_mission_repository import InMemoryMissionRepository
from adapters.outbound.reference_data import AGENCIES, BODIES
from adapters.outbound.seed_data import seed_requests
from domain.mission_dtos import MissionDTO


def _m(agency="NASA", body="mars"):
    return MissionDTO(id=str(uuid.uuid4()), name="X", type="ROVER", status="ACTIVE", agency_id=agency,
                      celestial_body_id=body, launch_year=2000)


async def _check_details(repo):
    known, unknown = _m(), _m("Приватна", "pluto")
    await repo.save_many([known, unknown])
    d = await repo.find_details(known.id)
    assert (d.id, d.agency.country, d.celestial_body.name) == (known.id, "США", "Марс")
    d = await repo.find_details(unknown.id)
    assert d.agency is None and d.celestial_body is None and d.agency_id == "Приватна"
    assert await repo.find_details("missing") is None


def test_details_in_memory():
    asyncio.run(_check_details(InMemoryMissionRepository()))


def test_reference_data_covers_seed_missions():
    agencies, bodies = {a.id for a in AGENCIES}, {b.id for b in BODIES}
    for r in seed_requests():
        assert r.agency_id in agencies and r.celestial_body_id in bodies


def _sql_repo(tmp_path):
    pytest.importorskip("aiosqlite")
    pytest.importorskip("asyncpg")
    from adapters.outbound.sql_mission_repository import SqlMissionRepository
    return SqlMissionRepository(f"sqlite+aiosqlite:///{tmp_path}/orm.db")


def test_relationships_load_related_objects(tmp_path):
    repo = _sql_repo(tmp_path)

    async def scenario():
        await repo.init_schema()
        await _check_details(repo)
        await repo.close()
    asyncio.run(scenario())


def test_reference_rows_are_merged_not_duplicated(tmp_path):
    repo = _sql_repo(tmp_path)
    from sqlalchemy import func, select, update
    from adapters.outbound.orm_models import AgencyRow

    async def scenario():
        await repo.init_schema()
        async with repo.engine.begin() as conn:
            await conn.execute(update(AgencyRow).where(AgencyRow.id == "NASA").values(country="?"))
        await repo.init_schema()   # повторний старт застосунку
        async with repo.engine.connect() as conn:
            assert (await conn.execute(select(func.count()).select_from(AgencyRow))).scalar_one() == len(AGENCIES)
            assert (await conn.execute(select(AgencyRow.country).where(AgencyRow.id == "NASA"))).scalar_one() == "США"
        await repo.close()
    asyncio.run(scenario())


def test_details_endpoint():
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient
    from app import create_app
    with TestClient(create_app(run_generator=False)) as c:
        m = c.get("/api/missions", params={"body": "moon"}).json()["items"][0]
        assert c.get(f"/api/missions/{m['id']}/details").json()["celestial_body"]["name"] == "Місяць"
        assert c.get("/api/missions/missing/details").status_code == 404
