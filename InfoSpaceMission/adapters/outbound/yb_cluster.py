"""Налаштування кластера YugabyteDB (п. 13): перелік вузлів, перевірка готовності, пул з'єднань.

YugabyteDB сама створює tablets, розподіляє їх по вузлах і тримає копії (RF=3). Тому тут немає
create_distributed_table, citus_add_node та інших команд Citus: достатньо знати адреси вузлів.
"""
import asyncio
import logging
from dataclasses import dataclass
from typing import List, Optional, Tuple
from urllib.parse import quote

import asyncpg
from sqlalchemy.engine import make_url

log = logging.getLogger(__name__)

DEFAULT_PORT = 5433   # YSQL-порт YugabyteDB


@dataclass(frozen=True)
class YbConn:
    user: str
    password: str
    database: str
    nodes: Tuple[Tuple[str, int], ...]   # (host, port) кожного вузла

    @classmethod
    def from_sqlalchemy_url(cls, url: str, nodes_spec: Optional[str] = None) -> "YbConn":
        """nodes_spec — "yb-1:5433,yb-2:5433,yb-3:5433" (змінна YB_HOSTS). Без неї — один вузол з URL."""
        u = make_url(url)
        nodes = parse_nodes(nodes_spec) if nodes_spec else [(u.host or "localhost", u.port or DEFAULT_PORT)]
        return cls(user=u.username or "yugabyte", password=u.password or "",
                   database=u.database or "yugabyte", nodes=tuple(nodes))

    @property
    def dsn(self) -> str:
        """DSN з усіма вузлами: asyncpg підключається до першого доступного."""
        hosts = ",".join(f"{h}:{p}" for h, p in self.nodes)
        return (f"postgresql://{quote(self.user)}:{quote(self.password)}@{hosts}/{self.database}")

    async def connect_to(self, host: str, port: int, timeout: float = 5) -> asyncpg.Connection:
        return await asyncpg.connect(host=host, port=port, user=self.user, password=self.password,
                                     database=self.database, timeout=timeout)

    async def connect_any(self, timeout: float = 5) -> asyncpg.Connection:
        """Перший доступний вузол. Таймаут — на кожен вузол окремо, тож «завислий» вузол
        не з'їдає час, відведений на решту."""
        error: Optional[BaseException] = None
        for host, port in self.nodes:
            try:
                return await self.connect_to(host, port, timeout=timeout)
            except (OSError, asyncio.TimeoutError, asyncpg.PostgresError) as e:
                error = e
        raise error if error else OSError("Не задано жодного вузла YugabyteDB")


def parse_nodes(spec: str) -> List[Tuple[str, int]]:
    """"yb-1:5433,yb-2:5433" -> [("yb-1", 5433), ("yb-2", 5433)]"""
    out = []
    for item in filter(None, (s.strip() for s in spec.split(","))):
        host, _, port = item.partition(":")
        out.append((host, int(port or DEFAULT_PORT)))
    return out


async def setup_cluster(conn_info: YbConn) -> bool:
    """Перевіряє, що хоча б один вузол відповідає і це YugabyteDB. Повертає True, якщо кластер готовий.
    Нічого не створює: таблиця missions створюється у репозиторії (init_schema)."""
    conn = await conn_info.connect_any(timeout=10)
    try:
        version = await conn.fetchval("SELECT version()")
        # version() у YugabyteDB: "PostgreSQL 15.2-YB-2.25.1.0-b0 on ..." — слова "YugabyteDB" там немає
        if "-YB-" not in version:
            raise RuntimeError(f"Підключення працює, але це не YugabyteDB: {version[:80]}")
        servers = await conn.fetchval("SELECT count(*) FROM yb_servers()")
        log.info("YugabyteDB готова: вузлів у кластері = %s", servers)
        return True
    finally:
        await conn.close()
