"""Composition root: тут адаптери під'єднуються до портів.

Сховища вибираються змінними оточення (див. docker-compose.yml):
  DATABASE_URL   -> YugabyteDB (основне сховище, один із вузлів)         інакше — у пам'яті
  YB_HOSTS       -> "host:port,..." усіх вузлів YugabyteDB (п. 13–14)    інакше — лише вузол з DATABASE_URL
  ES_URL         -> Elasticsearch (пошук, схожі місії)                 інакше — у пам'яті
  REDIS_URL      -> Redis (кеш пошуку й рекомендацій, останні запити)  інакше — у пам'яті
  TOPOLOGY_NAME  -> підпис топології в результатах замірів (напр. "3 воркери")
  BENCHMARK_FILE -> файл результатів замірів (спільний для всіх топологій)  інакше — у пам'яті
  SPOOL_DIR      -> тека для стану, що переживає падіння застосунку: копія буфера генератора і черга
                    доіндексації (docs/resilience.md)                  інакше — лише в пам'яті
  GENERATOR_RATE, GENERATOR_BUFFER -> початкова швидкість генератора і розмір буфера (рядків)
"""
import asyncio
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Callable, List, Optional

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from adapters.inbound.rest_api import (
    BenchmarkRestController, DataAdminRestController, GeneratorControlRestController,
    MetricsRestController, MissionQueryRestController, MissionRestController,
    MissionSearchRestController, ResilienceRestController, SearchSyncRestController, ShardingRestController,
)
from adapters.outbound.benchmark_store import make_store
from adapters.outbound.fake_generator import FakeGeneratorAdapter
from adapters.outbound.in_memory_mission_repository import (
    InMemoryMissionRepository, InMemoryMissionSearch, InMemoryRecentQueries,
    InMemoryRecommendationCache, InMemorySearchCache,
)
from adapters.outbound.seed_data import seed_requests
from adapters.outbound.state_files import FileBufferJournal, FileSearchBacklog, InMemorySearchBacklog
from application.benchmark_service import BenchmarkService
from application.data_admin_service import DataAdminService
from application.load_metrics import MetricsRecorder
from application.mapreduce_service import MapReduceService, ShardingService
from application.mission_ports import ClusterHealthPort
from application.mission_services import (
    MissionCommandService, MissionQueryService, MissionSearchService, RecommendationService,
)
from application.resilience_service import ResilienceService
from application.search_sync import SearchSync
from application.write_ledger import WriteLedger
from domain.mission_dtos import GeneratorSettingsDTO

logging.basicConfig(level=logging.INFO)
# Клієнт Elasticsearch логує кожен bulk-запит — під навантаженням це тисячі рядків логу за хвилину
logging.getLogger("elastic_transport.transport").setLevel(logging.WARNING)
log = logging.getLogger("app")

SEARCH_CACHE_TTL = int(os.getenv("SEARCH_CACHE_TTL", "300"))


async def _retry(name: str, fn: Callable, attempts: int = 30, delay: float = 2.0):
    """Контейнери БД стартують довше за застосунок — чекаємо їх готовності."""
    for i in range(1, attempts + 1):
        try:
            return await fn()
        except Exception as e:  # noqa: BLE001
            if i == attempts:
                raise
            log.info("%s ще не готовий (%s), спроба %d/%d", name, type(e).__name__, i, attempts)
            await asyncio.sleep(delay)


def create_app(run_generator: bool = True, database_url: Optional[str] = None,
               es_url: Optional[str] = None, redis_url: Optional[str] = None,
               yb_hosts: Optional[str] = None, benchmark_file: Optional[str] = None,
               spool_dir: Optional[str] = None) -> FastAPI:
    database_url = database_url or os.getenv("DATABASE_URL")
    es_url = es_url or os.getenv("ES_URL")
    redis_url = redis_url or os.getenv("REDIS_URL")
    yb_hosts = yb_hosts or os.getenv("YB_HOSTS")
    benchmark_file = benchmark_file if benchmark_file is not None else os.getenv("BENCHMARK_FILE", "")

    spool_dir = spool_dir if spool_dir is not None else os.getenv("SPOOL_DIR", "")

    startup: List[Callable] = []
    shutdown: List[Callable] = []

    # ---- Основне сховище (+ шардінг) ----
    if database_url:
        from adapters.outbound.sql_mission_repository import SqlMissionRepository
        repo = SqlMissionRepository(database_url, hosts=yb_hosts)
        startup.append(lambda: _retry("SQL", repo.init_schema))
        shutdown.append(repo.close)
    else:
        repo = InMemoryMissionRepository()

    topology = "у пам'яті (імітація 3 вузлів)"
    if database_url:
        from adapters.outbound.yb_cluster import YbConn, setup_cluster
        from adapters.outbound.yb_sharding_adapter import YbShardAdapter
        yb = YbConn.from_sqlalchemy_url(database_url, yb_hosts)
        topology = f"{len(yb.nodes)} вузли YugabyteDB"
        startup.append(lambda: _retry("YugabyteDB", lambda: setup_cluster(yb)))
        shards = YbShardAdapter(yb)
        shutdown.append(shards.close)
    elif isinstance(repo, InMemoryMissionRepository):
        from adapters.outbound.in_memory_shards import InMemoryShardCluster
        shards = InMemoryShardCluster(repo)
    else:
        shards = None
    topology = os.getenv("TOPOLOGY_NAME") or topology
    health = shards if isinstance(shards, ClusterHealthPort) else None

    # ---- Пошук ----
    if es_url:
        from adapters.outbound.elasticsearch_adapter import ElasticsearchMissionSearchAdapter
        search = ElasticsearchMissionSearchAdapter(es_url)

        async def init_search() -> None:
            try:
                await _retry("Elasticsearch", search.init_index, attempts=10)
            except Exception as e:  # noqa: BLE001 — без пошуку система корисна, тож стартуємо
                log.warning("Elasticsearch недоступний (%s) — стартуємо без пошуку, індекс наздожене пізніше",
                            type(e).__name__)

        startup.append(init_search)
        shutdown.append(search.close)
    else:
        search = InMemoryMissionSearch()

    # ---- Кеш ----
    if redis_url:
        from adapters.outbound.redis_adapter import (
            RedisRecentQueriesAdapter, RedisRecommendationCacheAdapter, RedisSearchCacheAdapter,
            make_client,
        )
        redis_client = make_client(redis_url)
        rec_cache = RedisRecommendationCacheAdapter(client=redis_client)
        search_cache = RedisSearchCacheAdapter(redis_client)
        recent = RedisRecentQueriesAdapter(redis_client)
        shutdown.append(rec_cache.close)
    else:
        rec_cache = InMemoryRecommendationCache()
        search_cache = InMemorySearchCache()
        recent = InMemoryRecentQueries()

    ledger = WriteLedger()
    sync = SearchSync(repo, search, FileSearchBacklog(f"{spool_dir}/search_backlog.txt") if spool_dir
                      else InMemorySearchBacklog())
    commands = MissionCommandService(repo, search, ledger, sync)
    generator = FakeGeneratorAdapter(
        commands, GeneratorSettingsDTO(docs_per_second=int(os.getenv("GENERATOR_RATE", "100"))),
        buffer_limit=int(os.getenv("GENERATOR_BUFFER", "100000")),
        journal=FileBufferJournal(f"{spool_dir}/buffer") if spool_dir else None)
    recorder = MetricsRecorder(repo, generator, ledger)
    resilience = ResilienceService(repo, ledger, generator, health, shards)
    generator.on_event = resilience.log_event
    sync.on_event = resilience.log_event
    benchmarks = BenchmarkService(generator, recorder, ledger, make_store(benchmark_file), health, topology)
    admin = DataAdminService(repo, search, search_cache, rec_cache, ledger, generator, sync)

    async def seed_if_empty() -> bool:
        """False — БД зараз не може порахувати рядки (напр. недоступний воркер)."""
        try:
            if await repo.count() == 0:
                await commands.create_missions(seed_requests())
                sync.check_empty = False   # щойно проіндексовано; Elasticsearch покаже це за ~1 с
            return True
        except Exception as e:  # noqa: BLE001
            log.warning("Дані поки недоступні (%s) — застосунок працює, спробуємо ще раз", type(e).__name__)
            return False

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        for step in startup:
            await step()
        seeded = await seed_if_empty()

        async def initial_count() -> None:
            # Точна кількість рядків — база для лічильника (application/write_ledger.py). На великій
            # таблиці count(*) триває хвилини, тож рахуємо у фоні: застосунок і генератор уже працюють,
            # а шапка показує «рахується…», доки не з'явиться точне число
            ready = seeded
            while True:
                try:
                    ready = ready or await seed_if_empty()
                    if ready:
                        await recorder.recount()
                        return
                except Exception as e:  # noqa: BLE001
                    log.warning("Початковий count(*) не вдався (%s) — повторимо за 10 с", e)
                await asyncio.sleep(10)

        tasks = [asyncio.create_task(recorder.run()), asyncio.create_task(resilience.run()),
                 asyncio.create_task(initial_count()), asyncio.create_task(sync.run())]
        if run_generator:
            tasks.append(asyncio.create_task(generator.run()))
        yield
        for t in tasks:
            t.cancel()
        await benchmarks.stop()
        for step in shutdown:
            await step()

    app = FastAPI(title="InfoSpaceMission", lifespan=lifespan)
    app.include_router(MissionSearchRestController(
        MissionSearchService(search, search_cache, recent, ttl_seconds=SEARCH_CACHE_TTL),
        RecommendationService(repo, search, rec_cache)).router)
    if shards is not None:
        app.include_router(ShardingRestController(ShardingService(shards), MapReduceService(shards)).router)
    app.include_router(SearchSyncRestController(sync).router)
    app.include_router(MissionQueryRestController(MissionQueryService(repo)).router)
    app.include_router(MissionRestController(commands).router)
    app.include_router(GeneratorControlRestController(generator, locked=benchmarks.is_running).router)
    app.include_router(MetricsRestController(recorder).router)
    app.include_router(BenchmarkRestController(benchmarks).router)
    app.include_router(DataAdminRestController(admin).router)
    app.include_router(ResilienceRestController(resilience).router)
    app.state.generator, app.state.recorder, app.state.ledger = generator, recorder, ledger
    app.state.resilience, app.state.benchmarks, app.state.shards = resilience, benchmarks, shards
    app.state.topology = topology
    # Статика останньою, щоб не перекривала /api
    app.mount("/", StaticFiles(directory=Path(__file__).parent / "static", html=True), name="static")
    return app


app = create_app()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=8000)
