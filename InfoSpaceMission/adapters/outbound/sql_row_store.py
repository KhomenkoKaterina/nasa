"""Рядки місій «як є» — для резервних копій і перенесення в іншу БД: PostgreSQL, YugabyteDB або SQLite.

Відрізняється від звичайного репозиторію тим, що зберігає і created_at (час вставки):
інакше після відновлення всі місії мали б однаковий «час появи».
"""
from datetime import datetime, timezone
from typing import Any, AsyncIterator, Dict, List

from sqlalchemy import select
from sqlalchemy.engine import URL, make_url

from adapters.outbound.sql_mission_repository import (
    _MAX_PARAMS, COLUMNS, MissionRow, SqlMissionRepository, _chunks, _values_insert,
)
from application.mission_ports import RowStorePort

ALL_COLUMNS = COLUMNS + ("created_at",)
_TABLE = MissionRow.__table__
_DRIVERS = {"postgresql": "postgresql+asyncpg", "postgres": "postgresql+asyncpg", "sqlite": "sqlite+aiosqlite"}


def parse_url(raw: str) -> URL:
    """Дозволяє коротку форму postgresql://… і sqlite:///… — асинхронний драйвер додається сам."""
    url = make_url(raw)
    driver = _DRIVERS.get(url.drivername.split("+")[0])
    if driver is None:
        raise ValueError(f"БД «{url.drivername}» не підтримується (є: postgresql, sqlite)")
    return url.set(drivername=driver)


def _row(mapping: Any) -> Dict[str, Any]:
    row = {c: mapping[c] for c in ALL_COLUMNS}
    moment: datetime = row["created_at"]
    # SQLite не зберігає часовий пояс; там завжди лежить UTC
    row["created_at"] = (moment.replace(tzinfo=timezone.utc) if moment.tzinfo is None
                         else moment.astimezone(timezone.utc))
    return row


class SqlRowStore(SqlMissionRepository, RowStorePort):
    async def prepare(self) -> None:
        await self.init_schema()

    async def read_batches(self, batch_size: int) -> AsyncIterator[List[Dict[str, Any]]]:
        last_id = ""
        while True:
            stmt = select(_TABLE).where(_TABLE.c.id > last_id).order_by(_TABLE.c.id).limit(batch_size)
            async with self._engine.connect() as conn:
                rows = [_row(m) for m in (await conn.execute(stmt)).mappings()]
            if not rows:
                return
            last_id = rows[-1]["id"]
            yield rows

    async def write_rows(self, rows: List[Dict[str, Any]]) -> None:
        if not rows:
            return
        if self._is_pg:
            # Той самий багаторядковий INSERT … ON CONFLICT, що й для повтору пачок генератора
            pool = await self._pg()
            async with pool.acquire() as conn, conn.transaction():
                for chunk in _chunks(rows, _MAX_PARAMS // len(ALL_COLUMNS)):
                    await conn.execute(_values_insert(len(chunk), ALL_COLUMNS),
                                       *[r[c] for r in chunk for c in ALL_COLUMNS])
            return
        from sqlalchemy.dialects.sqlite import insert
        async with self._engine.begin() as conn:
            await conn.execute(insert(_TABLE).on_conflict_do_nothing(index_elements=["id"]), rows)

    async def fetch_rows(self, ids: List[str]) -> List[Dict[str, Any]]:
        async with self._engine.connect() as conn:
            return [_row(m) for m in (await conn.execute(select(_TABLE).where(_TABLE.c.id.in_(ids)))).mappings()]
