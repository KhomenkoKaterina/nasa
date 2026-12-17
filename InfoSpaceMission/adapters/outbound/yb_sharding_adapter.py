"""Адаптер шардингу YugabyteDB для демонстрації (п. 13) і map-фази (п. 14).

У YugabyteDB «шард» — це tablet: рядки діляться на tablets за хешем id, кожен tablet має копії на вузлах.
* distribution() — рядки на кожному tablet (за хешем id) і склад вузлів;
* explain()      — план точкового запиту за id і запиту без фільтра;
* placements()/run_map() — map-фаза: один запит до кластера (копії дублюються, по вузлах не сумуємо).

ПЕРЕВІРИТИ НА ЗАПУЩЕНОМУ КЛАСТЕРІ: назви системних функцій і колонок YugabyteDB —
yb_servers(), yb_local_tablets, yb_hash_code(); формат partition_key_start/end (_hash_range).
"""
import asyncio
import re
import time
from collections import Counter, defaultdict
from typing import Any, Dict, List, Optional, Tuple

import asyncpg

from adapters.outbound.yb_cluster import YbConn
from application.mission_ports import ClusterHealthPort, ShardingInfoPort, ShardMapPort
from domain.mission_dtos import (
    ExplainDTO, NodeHealthDTO, NodeTotalDTO, ShardDistributionDTO, ShardInfoDTO,
)

DISTRIBUTION_COLUMN = "id"
_BODY_RE = re.compile(r"^[a-z0-9_-]{1,64}$")
_CLUSTER_NODE = "кластер"   # map-фаза йде одним запитом до кластера, а не по вузлах

# Лише tablets нашої таблиці в поточній БД (не індексів і не однойменних таблиць інших баз)
_TABLETS = ("FROM yb_local_tablets WHERE table_name = 'missions' "
            "AND namespace_name = current_database()")

_SQL = {
    "decades": """
        SELECT (launch_year / 10) * 10 AS decade,
               count(*) AS total,
               count(*) FILTER (WHERE upper(status) = 'COMPLETED') AS completed,
               count(*) FILTER (WHERE upper(status) = 'FAILED') AS failed
        FROM missions WHERE created_at <= $1 GROUP BY 1""",
    "terms": """
        SELECT lower(celestial_body_id) AS body, w AS term, count(*) AS cnt
        FROM missions, regexp_split_to_table(lower(report), '[^a-z]+') AS w
        WHERE w <> '' AND created_at <= $1 GROUP BY 1, 2""",
}


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class YbShardAdapter(ShardingInfoPort, ShardMapPort, ClusterHealthPort):
    HEALTH_TIMEOUT = 2.0

    def __init__(self, conn_info: YbConn):
        self._conn = conn_info
        self._pool: Optional[asyncpg.Pool] = None

    async def _get_pool(self) -> asyncpg.Pool:
        if self._pool is None:
            self._pool = await asyncpg.create_pool(dsn=self._conn.dsn, min_size=1, max_size=4)
        return self._pool

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()

    # ---------- ClusterHealthPort ----------
    async def _ping(self, host: str, port: int) -> Tuple[bool, Optional[float], Optional[str]]:
        start = time.perf_counter()
        try:
            conn = await self._conn.connect_to(host, port, timeout=self.HEALTH_TIMEOUT)
            try:
                await conn.fetchval("SELECT 1", timeout=self.HEALTH_TIMEOUT)
            finally:
                await conn.close()
            return True, round((time.perf_counter() - start) * 1000, 1), None
        except Exception as e:  # noqa: BLE001
            return False, None, f"{type(e).__name__}: {str(e)[:160]}"

    async def _tablet_count(self, host: str, port: int) -> int:
        """Скільки tablets таблиці missions має копію на цьому вузлі."""
        try:
            conn = await self._conn.connect_to(host, port, timeout=self.HEALTH_TIMEOUT)
            try:
                return int(await conn.fetchval("SELECT count(*) " + _TABLETS, timeout=self.HEALTH_TIMEOUT))
            finally:
                await conn.close()
        except Exception:  # noqa: BLE001 — вузол відповідає, але метадані ще недоступні
            return 0

    async def health(self) -> List[NodeHealthDTO]:
        pings = await asyncio.gather(*(self._ping(h, p) for h, p in self._conn.nodes))
        out = []
        for (host, port), (up, ms, err) in zip(self._conn.nodes, pings):
            shards = await self._tablet_count(host, port) if up else 0
            out.append(NodeHealthDTO(node=f"{host}:{port}", role="yb-node", up=up, latency_ms=ms,
                                     shards=shards, error=err))
        return out

    # ---------- ShardingInfoPort ----------
    async def distribution(self) -> ShardDistributionDTO:
        """Рядки на кожному tablet. Лічильник іде через кластер (запит до будь-якого живого вузла)."""
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            tablets = await conn.fetch(
                "SELECT tablet_id, partition_key_start, partition_key_end " + _TABLETS +
                " ORDER BY partition_key_start NULLS FIRST")
            total = await conn.fetchval("SELECT count(*) FROM missions")
            shards = []
            for i, t in enumerate(tablets):
                lo, hi = _hash_bounds(t["partition_key_start"], t["partition_key_end"])
                rows = await conn.fetchval(
                    "SELECT count(*) FROM missions WHERE yb_hash_code(id) >= $1 AND yb_hash_code(id) < $2",
                    lo, hi)
                shards.append(ShardInfoDTO(shard_id=i, node=f"tablet {str(t['tablet_id'])[:8]}",
                                           rows=int(rows), size_bytes=0))
        nodes = [NodeTotalDTO(node=f"{h}:{p}", shards=len(tablets), rows=int(total))
                 for h, p in self._conn.nodes]   # копії на кожному вузлі — рядки однакові
        return ShardDistributionDTO(distribution_column=DISTRIBUTION_COLUMN, total_rows=int(total),
                                    shards=shards, nodes=nodes)

    async def explain(self, body: str) -> List[ExplainDTO]:
        body = body.lower()
        if not _BODY_RE.match(body):
            raise ValueError("Некоректна назва небесного тіла")
        queries = [
            (f"Запит за тілом ({body})",
             f"SELECT count(*) FROM missions WHERE lower(celestial_body_id) = {_lit(body)}"),
            ("Запит без фільтра", "SELECT count(*) FROM missions"),
        ]
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow("SELECT id FROM missions LIMIT 1")
            if row:
                queries.append(("Точковий запит за id (ключ розподілу)",
                                f"SELECT * FROM missions WHERE id = {_lit(row['id'])}"))
            out = []
            for label, sql in queries:
                plan = "\n".join(r[0] for r in await conn.fetch("EXPLAIN " + sql))
                out.append(ExplainDTO(label=label, sql=sql, task_count=None, plan=plan))
        return out

    async def rebalance(self) -> str:
        return "YugabyteDB переносить tablets між вузлами сама; ручного запуску немає"

    async def rebalance_status(self) -> Dict[str, Any]:
        return {"state": "автоматично (YugabyteDB)"}

    # ---------- ShardMapPort ----------
    async def placements(self) -> Dict[str, List[str]]:
        return {_CLUSTER_NODE: ["missions"]}

    @staticmethod
    def _fold(job: str, records, acc: Any) -> Any:
        if job == "decades":
            for r in records:
                cur = acc.setdefault(int(r["decade"]), [0, 0, 0])
                cur[0] += r["total"]
                cur[1] += r["completed"]
                cur[2] += r["failed"]
        else:
            for r in records:
                acc.setdefault(r["body"], Counter())[r["term"]] += r["cnt"]
        return acc

    @staticmethod
    def _finish(job: str, acc: Any) -> Any:
        return acc if job == "decades" else {b: dict(c) for b, c in acc.items()}

    async def cutoff(self) -> Any:
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            return await conn.fetchval("SELECT now() - interval '2 seconds'")

    async def run_map(self, node: str, shard_tables: List[str], job: str,
                      cutoff: Optional[Any] = None) -> Tuple[int, Any]:
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetchval("SELECT count(*) FROM missions WHERE created_at <= $1", cutoff)
            acc = self._fold(job, await conn.fetch(_SQL[job], cutoff), {})
        return int(rows), self._finish(job, acc)

    async def run_on_coordinator(self, job: str, cutoff: Optional[Any] = None) -> Any:
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            return self._finish(job, self._fold(job, await conn.fetch(_SQL[job], cutoff), {}))


def _hash_bounds(start: Any, end: Any) -> Tuple[int, int]:
    """Межі tablet у хеш-просторі (0..65535). Формат partition_key_* перевірити на кластері:
    тут очікується hex-рядок (напр. '4000'); порожнє значення — початок/кінець простору."""
    def conv(v: Any, default: int) -> int:
        # partition_key_* має тип bytea: на краях простору приходить порожнє b"", а не NULL
        if isinstance(v, (bytes, bytearray, memoryview)):
            v = bytes(v).hex()
        if v is None or v == "":
            return default
        return int(str(v), 16)
    return conv(start, 0), conv(end, 65536)
