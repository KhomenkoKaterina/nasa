"""Доіндексація: повертає пошуковий індекс (Elasticsearch) у відповідність до SQL після збою.

SQL — джерело істини. Якщо Elasticsearch не прийняв зміну, id рядка потрапляє в чергу (у файлі, тож
переживає перезапуск). Щойно Elasticsearch відповідає, для кожного id береться ПОТОЧНИЙ стан із SQL:
рядок є — індексуємо, немає — видаляємо з індексу. Тому вставки, зміни й видалення обробляються однаково.

Якщо id забагато (довгий збій під навантаженням) або вони невідомі (масова зміна за фільтром),
індекс перебудовується повністю; на цей час пошук показує не всі місії.
"""
import asyncio
import logging
from itertools import islice
from typing import Callable, Dict, List, Set

from application.mission_ports import MissionRepositoryPort, MissionSearchPort, SearchBacklogPort
from domain.mission_dtos import MissionDTO, SearchSyncStatusDTO

log = logging.getLogger(__name__)


class SearchSync:
    INTERVAL = 5.0
    CHUNK = 1000

    def __init__(self, repo: MissionRepositoryPort, search: MissionSearchPort, backlog: SearchBacklogPort,
                 max_ids: int = 200_000):
        self._repo = repo
        self._search = search
        self._backlog = backlog
        self._max_ids = max_ids
        self.on_event: Callable[[str, str], None] = lambda level, msg: None
        ids, self._full = backlog.load()
        self._ids: Set[str] = set(ids)
        self._full_requests = 0       # щоб запит, який надійшов під час перебудови, не загубився
        self._rebuilding = False
        self._failing = False
        self.check_empty = True       # один раз перевірити: індекс порожній, а SQL — ні?

    # ---------- Що треба доіндексувати ----------
    def mark(self, ids: List[str]) -> None:
        if self._full and not self._rebuilding:
            return   # повна перебудова й так підхопить ці рядки
        new = [i for i in ids if i not in self._ids]
        if not new:
            return
        self._ids.update(new)
        if len(self._ids) > self._max_ids:
            self.mark_full()
        else:
            self._backlog.add(new)

    def mark_full(self) -> None:
        self._full = True
        self._full_requests += 1
        self._ids.clear()
        self._backlog.replace([], full=True)

    def status(self) -> SearchSyncStatusDTO:
        return SearchSyncStatusDTO(pending=len(self._ids), full=self._full, rebuilding=self._rebuilding)

    # ---------- Робота ----------
    async def run(self) -> None:
        while True:
            try:
                await self.step()
                self._failing = False
            except Exception as e:  # noqa: BLE001 — Elasticsearch або БД ще недоступні: спробуємо згодом
                if not self._failing:
                    self._failing = True
                    log.warning("Доіндексація чекає: %s: %s", type(e).__name__, str(e)[:200])
            await asyncio.sleep(self.INTERVAL)

    async def step(self) -> None:
        if self.check_empty:
            if await self._search.count() == 0 and await self._repo.count() > 0:
                self.mark_full()
            self.check_empty = False
        if not self._full and not self._ids:
            return
        done = 0
        if self._full:
            done += await self._rebuild()
        while self._ids and not self._full:
            ids = list(islice(self._ids, self.CHUNK))
            rows = {m.id: m for m in await self._repo.find_by_ids(ids)}
            changed = await self._push(ids, rows)
            self._ids.difference_update(set(ids) - changed)
            done += len(ids) - len(changed)
            await asyncio.sleep(0)
        self._backlog.replace(list(self._ids), full=self._full)
        if not self._full:
            self.on_event("ok", f"Пошуковий індекс наздогнав БД: опрацьовано {done} місій")

    async def _push(self, ids: List[str], rows: Dict[str, MissionDTO]) -> Set[str]:
        """Записує стан рядків в індекс. Повертає id, які тим часом змінились у SQL: їх треба повторити,
        інакше старий стан міг би перезаписати новіший."""
        if rows:
            await self._search.index_many(list(rows.values()))
        gone = [i for i in ids if i not in rows]
        if gone:
            await self._search.delete_ids(gone)
        now = {m.id: m for m in await self._repo.find_by_ids(ids)}
        return {i for i in ids if now.get(i) != rows.get(i)}

    async def _rebuild(self) -> int:
        request = self._full_requests
        self._rebuilding = True
        done = 0
        try:
            self._ids.clear()
            await self._search.clear()
            async for batch in self._repo.iter_batches(self.CHUNK):
                rows = {m.id: m for m in batch}
                self.mark(list(await self._push(list(rows), rows)))
                done += len(batch)
            if request == self._full_requests:
                self._full = False
        finally:
            self._rebuilding = False
        return done
