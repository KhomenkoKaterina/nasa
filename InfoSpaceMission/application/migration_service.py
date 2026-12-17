"""Перенесення даних в іншу БД або на інший сервер (команда: tools/migrate.py, опис: docs/migration.md).

1. Цільова таблиця створюється, якщо її немає. Якщо в ній уже є рядки, перенесення не починається
   (щоб не змішати дані), хіба що явно продовжуємо перерване (resume=True).
2. Рядки читаються пачками за зростанням id і пишуться ідемпотентно: рядки, які вже є в цілі,
   пропускаються. Тому перерване перенесення можна просто запустити ще раз.
3. Перевірка: кожен рядок джерела порівнюється з рядком цілі за всіма полями.

Джерело лише читається. Під час перенесення запис треба зупинити: id випадкові (UUIDv4), тож рядок,
доданий посеред читання, може опинитися «позаду» і не потрапити в ціль. Перевірка це покаже.
"""
from dataclasses import dataclass, field
from typing import Callable, List

from application.mission_ports import RowStorePort

MAX_EXAMPLES = 5
Progress = Callable[[str, int, int], None]   # (етап, зроблено рядків, усього рядків)


class TargetNotEmptyError(Exception):
    def __init__(self, rows: int):
        super().__init__(f"У цільовій БД вже є {rows} рядків")
        self.rows = rows


@dataclass
class VerifyReport:
    source_rows: int = 0
    target_rows: int = 0
    missing: int = 0      # є в джерелі, немає в цілі
    different: int = 0    # є в обох, але поля відрізняються
    examples: List[str] = field(default_factory=list)   # кілька id проблемних рядків

    @property
    def extra(self) -> int:
        """Рядки цілі, яких немає в джерелі."""
        return self.target_rows - (self.source_rows - self.missing)

    @property
    def ok(self) -> bool:
        return not (self.missing or self.different or self.extra)


class MigrationService:
    def __init__(self, source: RowStorePort, target: RowStorePort,
                 on_progress: Progress = lambda stage, done, total: None):
        self._source = source
        self._target = target
        self._progress = on_progress

    async def copy(self, batch_size: int = 1000, resume: bool = False) -> int:
        """Повертає кількість прочитаних із джерела рядків."""
        total = await self._source.count()   # спершу джерело: якщо воно недоступне, ціль не чіпаємо
        await self._target.prepare()
        existing = await self._target.count()
        if existing and not resume:
            raise TargetNotEmptyError(existing)
        done = 0
        async for rows in self._source.read_batches(batch_size):
            await self._target.write_rows(rows)
            done += len(rows)
            self._progress("Перенесення", done, total)
        return done

    async def verify(self, batch_size: int = 1000) -> VerifyReport:
        rep = VerifyReport()
        total = await self._source.count()
        async for rows in self._source.read_batches(batch_size):
            found = {r["id"]: r for r in await self._target.fetch_rows([r["id"] for r in rows])}
            for r in rows:
                other = found.get(r["id"])
                if other == r:
                    continue
                if other is None:
                    rep.missing += 1
                else:
                    rep.different += 1
                if len(rep.examples) < MAX_EXAMPLES:
                    rep.examples.append(r["id"])
            rep.source_rows += len(rows)
            self._progress("Перевірка", rep.source_rows, total)
        rep.target_rows = await self._target.count()
        return rep
