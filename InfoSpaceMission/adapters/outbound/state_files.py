"""Стан, який має пережити падіння застосунку (тека SPOOL_DIR, у Docker — окремий том).

Файли скидаються в ОС після кожного запису (flush), але без fsync: дані переживають падіння процесу
й контейнера; при раптовому вимкненні живлення останні секунди можуть загубитися.
"""
import logging
from pathlib import Path
from typing import List, Tuple

from application.mission_ports import BufferJournalPort, SearchBacklogPort
from domain.mission_dtos import MissionDTO

log = logging.getLogger(__name__)


class FileBufferJournal(BufferJournalPort):
    """Одна пачка буфера — один файл JSONL. Пачку записано в БД — файл видаляється."""

    def __init__(self, directory: str):
        self._dir = Path(directory)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._next = max((int(p.stem) for p in self._files()), default=0) + 1

    def _files(self) -> List[Path]:
        return sorted(p for p in self._dir.glob("*.jsonl") if p.stem.isdigit())

    def new_key(self) -> str:
        key = f"{self._next:012d}"
        self._next += 1
        return key

    def append(self, key: str, rows: List[MissionDTO]) -> None:
        with open(self._dir / f"{key}.jsonl", "a", encoding="utf-8") as f:
            f.write("".join(m.model_dump_json() + "\n" for m in rows))

    def remove(self, key: str) -> None:
        (self._dir / f"{key}.jsonl").unlink(missing_ok=True)

    def load(self) -> List[Tuple[str, List[MissionDTO]]]:
        out = []
        for path in self._files():
            rows = []
            for line in path.read_bytes().splitlines():
                try:
                    rows.append(MissionDTO.model_validate_json(line))
                except ValueError:   # застосунок упав посеред запису рядка
                    log.warning("Буфер %s: обірваний рядок пропущено", path.name)
            if rows:
                out.append((path.stem, rows))
            else:
                path.unlink()
        return out


class FileSearchBacklog(SearchBacklogPort):
    def __init__(self, path: str):
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)

    def load(self) -> Tuple[List[str], bool]:
        if not self._path.exists():
            return [], False
        lines = self._path.read_text(encoding="utf-8").split()
        return [x for x in lines if x != "*"], "*" in lines

    def add(self, ids: List[str]) -> None:
        with open(self._path, "a", encoding="utf-8") as f:
            f.write("".join(i + "\n" for i in ids))

    def replace(self, ids: List[str], full: bool) -> None:
        tmp = self._path.with_suffix(".tmp")
        tmp.write_text("".join(i + "\n" for i in (["*"] if full else []) + ids), encoding="utf-8")
        tmp.replace(self._path)


class InMemorySearchBacklog(SearchBacklogPort):
    """Без Docker і в тестах: черга живе лише в SearchSync."""

    def load(self) -> Tuple[List[str], bool]:
        return [], False

    def add(self, ids: List[str]) -> None: ...

    def replace(self, ids: List[str], full: bool) -> None: ...
