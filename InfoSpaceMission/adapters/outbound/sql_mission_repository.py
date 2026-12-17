"""SQL-адаптер основного сховища (PostgreSQL / YugabyteDB через SQLAlchemy async + asyncpg).
Працює з будь-якою БД, яку підтримує SQLAlchemy async (у тестах — SQLite через aiosqlite).

Ключ шардування (п. 13): id (UUIDv4) з хеш-розподілом YugabyteDB — рівномірно по tablets,
а пошук місії за id іде рівно в один шард. Обґрунтування й заміри — docs/db_topology.md.
"""
import logging
from urllib.parse import quote
from datetime import datetime
from typing import AsyncIterator, Dict, List, Optional

import asyncpg
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.orm import selectinload

from adapters.outbound.orm_models import AgencyRow, Base, CelestialBodyRow, MissionRow
from adapters.outbound.reference_data import AGENCIES, BODIES
from adapters.outbound.yb_cluster import YbConn
from application.mission_ports import MissionRepositoryPort
from domain.mission_dtos import MissionDetailsDTO, MissionDTO, MissionFilter

DISTRIBUTION_COLUMN = "id"
# Порядок колонок для COPY / INSERT … VALUES; created_at заповнює БД (DEFAULT now())
COLUMNS = ("id", "name", "type", "status", "agency_id", "celestial_body_id", "launch_year",
           "description", "report")
_MAX_PARAMS = 32_000


def _chunks(items: list, size: int):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def _values_insert(rows: int, columns=COLUMNS) -> str:
    n = len(columns)
    values = ",".join("(" + ",".join(f"${r * n + c + 1}" for c in range(n)) + ")" for r in range(rows))
    return (f"INSERT INTO missions ({', '.join(columns)}) VALUES {values} "
            f"ON CONFLICT (id) DO NOTHING")

log = logging.getLogger(__name__)

# (Раніше тут були параметри Citus citus.max_cached_conns_per_worker; YugabyteDB їх не знає, тому прибрано.)
# COPY у кілька шардів одного воркера відкриває кілька з'єднань на нього (замір нижче — з 12 шардами,
# по 4 на воркер) — без кешу кожна пачка заново встановлювала
# SSL-з'єднання й запускала процеси на воркерах (замір: ~2 с на пачку з 1000 рядків, CPU воркерів 100+ %).
# Для звичайного PostgreSQL параметр із крапкою — просто невідомий користувацький параметр, він не заважає
YB_SESSION_SETTINGS: dict = {}
VACUUM_TIMEOUT_S = 24 * 3600


class SqlMissionRepository(MissionRepositoryPort):
    def __init__(self, url: str = "postgresql+asyncpg://space:space@localhost:5432/space",
                 engine: Optional[AsyncEngine] = None, hosts: Optional[str] = None):
        # hosts — "yb-1:5433,yb-2:5433,yb-3:5433": і ORM, і пул asyncpg переходять на живий вузол.
        # Передається явно (а не береться зі змінної оточення), щоб інша БД — напр. ціль міграції —
        # не підключилась до вузлів основного кластера
        self._hosts = hosts
        self._engine = engine or self._make_engine(url, hosts)
        self._session = async_sessionmaker(self._engine, expire_on_commit=False)
        # Окремий пул asyncpg для масового запису (COPY) і службових команд (VACUUM, розмір).
        # Лише для PostgreSQL; на SQLite (тести) ті самі методи йдуть через SQLAlchemy Core
        self._pg_pool: Optional[asyncpg.Pool] = None
        self._is_yb: Optional[bool] = None

    @staticmethod
    def _make_engine(url: str, hosts: Optional[str]) -> AsyncEngine:
        if not hosts or not url.startswith("postgresql"):
            return create_async_engine(url, pool_pre_ping=True)
        cluster = YbConn.from_sqlalchemy_url(url, hosts)

        async def connect():
            return await cluster.connect_any()

        return create_async_engine(url, pool_pre_ping=True, async_creator=connect)

    @property
    def engine(self) -> AsyncEngine:
        return self._engine

    async def init_schema(self) -> None:
        async with self._engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            if conn.dialect.name == "postgresql":
                # Міграція для бази, створеної до появи created_at. Спершу перевіряємо, чи вона потрібна:
                # ALTER розповсюджується на всі вузли кластера; зайвий ALTER зайняв би час на великій таблиці
                has_column = (await conn.execute(text(
                    "SELECT count(*) FROM pg_attribute WHERE attrelid = 'missions'::regclass "
                    "AND attname = 'created_at' AND NOT attisdropped"))).scalar_one()
                if not has_column:
                    await conn.execute(text("ALTER TABLE missions ADD COLUMN "
                                            "created_at timestamptz NOT NULL DEFAULT now()"))
        # merge: немає такого рядка — INSERT, змінився — UPDATE, такий самий — нічого
        async with self._session.begin() as s:
            for a in AGENCIES:
                await s.merge(AgencyRow(**a.model_dump()))
            for b in BODIES:
                await s.merge(CelestialBodyRow(**b.model_dump()))

    async def close(self) -> None:
        if self._pg_pool is not None:
            await self._pg_pool.close()
        await self._engine.dispose()

    @property
    def _is_pg(self) -> bool:
        return self._engine.dialect.name == "postgresql"

    async def _pg(self) -> asyncpg.Pool:
        if self._pg_pool is None:
            u = self._engine.url
            # asyncpg підключається до першого доступного: вимкнений вузол не зупиняє пул
            hosts = self._hosts or f"{u.host or 'localhost'}:{u.port or 5433}"
            dsn = (f"postgresql://{quote(u.username or '')}:{quote(u.password or '')}@{hosts}"
                   f"/{u.database}")
            self._pg_pool = await asyncpg.create_pool(
                dsn=dsn, min_size=1, max_size=40,
                # Зависла операція (вузол «завис», а не впав) не блокує генератор назавжди
                command_timeout=120)
        return self._pg_pool

    @staticmethod
    def _where(stmt, flt: Optional[MissionFilter]):
        if flt is None:
            return stmt
        if flt.body:
            stmt = stmt.where(func.lower(MissionRow.celestial_body_id) == flt.body.lower())
        if flt.type:
            stmt = stmt.where(func.lower(MissionRow.type) == flt.type.lower())
        if flt.status:
            stmt = stmt.where(func.lower(MissionRow.status) == flt.status.lower())
        if flt.year_from is not None:
            stmt = stmt.where(MissionRow.launch_year >= flt.year_from)
        if flt.year_to is not None:
            stmt = stmt.where(MissionRow.launch_year <= flt.year_to)
        return stmt

    async def save(self, mission: MissionDTO) -> None:
        await self.save_many([mission])

    async def save_many(self, missions: List[MissionDTO]) -> None:
        async with self._session.begin() as s:
            s.add_all(MissionRow.from_dto(m) for m in missions)

    async def find_by_id(self, mission_id: str) -> Optional[MissionDTO]:
        # Фільтр за колонкою розподілу -> YugabyteDB шукає рядок в одному tablet
        async with self._session() as s:
            row = await s.get(MissionRow, mission_id)
            return row.to_dto() if row else None

    async def find_details(self, mission_id: str) -> Optional[MissionDetailsDTO]:
        # selectinload — окремі короткі запити до довідників замість JOIN розподіленої таблиці зі звичайними
        stmt = (select(MissionRow).where(MissionRow.id == mission_id)
                .options(selectinload(MissionRow.agency), selectinload(MissionRow.celestial_body)))
        async with self._session() as s:
            row = (await s.scalars(stmt)).one_or_none()
            return row.to_details() if row else None

    async def find_by_ids(self, ids: List[str]) -> List[MissionDTO]:
        if not ids:
            return []
        async with self._session() as s:
            return [r.to_dto() for r in (await s.scalars(select(MissionRow).where(MissionRow.id.in_(ids)))).all()]

    async def find_by_filters(self, flt: MissionFilter) -> List[MissionDTO]:
        stmt = (self._where(select(MissionRow), flt)
                .order_by(MissionRow.launch_year.desc(), MissionRow.name, MissionRow.id)
                .offset(flt.offset).limit(flt.limit))
        async with self._session() as s:
            return [r.to_dto() for r in (await s.scalars(stmt)).all()]

    async def count(self, flt: Optional[MissionFilter] = None) -> int:
        stmt = self._where(select(func.count()).select_from(MissionRow), flt)
        async with self._session() as s:
            return int((await s.execute(stmt)).scalar_one())

    async def iter_batches(self, batch_size: int = 1000) -> AsyncIterator[List[MissionDTO]]:
        last_id = ""
        while True:
            stmt = (select(MissionRow).where(MissionRow.id > last_id)
                    .order_by(MissionRow.id).limit(batch_size))
            async with self._session() as s:
                rows = (await s.scalars(stmt)).all()
            if not rows:
                return
            last_id = rows[-1].id
            yield [r.to_dto() for r in rows]

    # ---------- Масовий запис і модифікації (навантажувальне тестування) ----------
    async def insert_bulk(self, missions: List[MissionDTO], idempotent: bool = False) -> int:
        if not missions:
            return 0
        if not self._is_pg:
            return await self._insert_core(missions, idempotent)
        pool = await self._pg()
        async with pool.acquire() as conn:
            if idempotent:
                # Повтор після збою: ON CONFLICT пропускає рядки, які вже записались раніше.
                # Пачка — одна розподілена транзакція: або вся, або нічого (кворум реплік)
                added = 0
                async with conn.transaction():
                    for chunk in _chunks(missions, _MAX_PARAMS // len(COLUMNS)):
                        status = await conn.execute(_values_insert(len(chunk)),
                                                    *[getattr(m, c) for m in chunk for c in COLUMNS])
                        added += int(status.split()[-1])   # "INSERT 0 <кількість доданих>"
                return added
            # COPY — найшвидший шлях; атомарний: або вся пачка, або нічого
            await conn.copy_records_to_table(
                "missions", columns=list(COLUMNS),
                records=[tuple(getattr(m, c) for c in COLUMNS) for m in missions])
            return len(missions)

    async def _insert_core(self, missions: List[MissionDTO], idempotent: bool) -> int:
        if self._engine.dialect.name == "sqlite":
            from sqlalchemy.dialects.sqlite import insert as dialect_insert
        else:
            from sqlalchemy.dialects.postgresql import insert as dialect_insert
        stmt = dialect_insert(MissionRow.__table__)
        if idempotent:
            stmt = stmt.on_conflict_do_nothing(index_elements=["id"])
        async with self._engine.begin() as conn:
            return (await conn.execute(stmt, [m.model_dump(include=set(COLUMNS)) for m in missions])).rowcount

    async def update_status(self, ids: List[str], status: str) -> int:
        if not ids:
            return 0
        # Фільтр за колонкою розподілу: UPDATE іде лише в tablets, де лежать ці id
        stmt = update(MissionRow).where(MissionRow.id.in_(ids)).values(status=status)
        async with self._engine.begin() as conn:
            return (await conn.execute(stmt)).rowcount or 0

    async def update_status_by_filter(self, flt: MissionFilter, status: str) -> int:
        stmt = self._where(update(MissionRow), flt).values(status=status)
        async with self._engine.begin() as conn:
            return (await conn.execute(stmt)).rowcount or 0

    async def delete_ids(self, ids: List[str]) -> int:
        if not ids:
            return 0
        async with self._engine.begin() as conn:
            return (await conn.execute(delete(MissionRow).where(MissionRow.id.in_(ids)))).rowcount or 0

    async def delete_by_filter(self, flt: MissionFilter) -> int:
        async with self._engine.begin() as conn:
            return (await conn.execute(self._where(delete(MissionRow), flt))).rowcount or 0

    async def delete_all(self) -> None:
        async with self._engine.begin() as conn:
            if self._is_pg:
                # TRUNCATE в YugabyteDB звільняє місце на всіх вузлах
                await conn.execute(text("TRUNCATE missions"))
            else:
                await conn.execute(delete(MissionRow))

    async def storage_bytes(self) -> Optional[int]:
        if not self._is_pg:
            return None
        pool = await self._pg()
        async with pool.acquire() as conn:
            # YugabyteDB: pg_total_relation_size рахує розмір таблиці по всіх tablets і вузлах
            size = await conn.fetchval("SELECT pg_total_relation_size('missions')", timeout=15)
            return None if size is None else int(size)   # одразу після старту розмір ще невідомий

    async def vacuum(self, full: bool = False) -> None:
        # YugabyteDB (LSM-сховище) сама прибирає старі версії рядків; VACUUM тут не потрібен.
        # Метод лишено для сумісності з інтерфейсом порту — він нічого не робить.
        return

    # ---------- Точний підрахунок без зупинки запису ----------
    async def db_now(self) -> Optional[datetime]:
        """Поточний час за годинником координатора (той самий годинник, що заповнює created_at)."""
        if not self._is_pg:
            return None
        pool = await self._pg()
        async with pool.acquire() as conn:
            return await conn.fetchval("SELECT now()")

    async def count_created_before(self, moment: datetime) -> int:
        """count(*) лише рядків, вставлених до моменту: нові вставки під час підрахунку не враховуються,
        тож запис може тривати, поки (довго) рахується велика таблиця."""
        async with self._session() as s:
            stmt = select(func.count()).select_from(MissionRow).where(MissionRow.created_at <= moment)
            return int((await s.execute(stmt)).scalar_one())