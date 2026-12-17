"""Файл резервної копії: JSONL у gzip. Останній рядок — {"rows": N}: без нього файл вважається неповним."""
import gzip
import json
import os
from datetime import datetime
from pathlib import Path
from typing import Any, AsyncIterator, Dict, Iterator, List

Row = Dict[str, Any]


class BackupError(Exception):
    pass


async def write_backup(path: Path, batches: AsyncIterator[List[Row]]) -> int:
    """Пише в тимчасовий файл і перейменовує лише готовий, тож обірвана копія не схожа на справжню."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    n = 0
    try:
        with open(tmp, "wb") as raw:
            with gzip.open(raw, "wt", encoding="utf-8", compresslevel=5) as f:
                async for rows in batches:
                    for r in rows:
                        f.write(json.dumps({**r, "created_at": r["created_at"].isoformat()}, ensure_ascii=False) + "\n")
                    n += len(rows)
                f.write(json.dumps({"rows": n}) + "\n")
            raw.flush()
            os.fsync(raw.fileno())
        if n == 0:
            raise BackupError("У БД немає місій — порожню копію не створюю")
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)
    return n


def read_backup(path: Path, batch_size: int = 1000) -> Iterator[List[Row]]:
    """Пачки рядків. Пошкоджений або неповний файл — BackupError (можливо, вже після частини пачок,
    тому перед відновленням викликають check_backup)."""
    batch: List[Row] = []
    n, expected = 0, None
    try:
        with gzip.open(path, "rt", encoding="utf-8") as f:
            for line in f:
                row = json.loads(line)
                if "id" not in row:
                    expected = row["rows"]
                    continue
                row["created_at"] = datetime.fromisoformat(row["created_at"])
                batch.append(row)
                n += 1
                if len(batch) >= batch_size:
                    yield batch
                    batch = []
    except (OSError, EOFError, ValueError, KeyError, TypeError) as e:
        raise BackupError(f"Файл {path} не читається або пошкоджений: {e}") from e
    if expected != n:
        raise BackupError(f"Файл {path} неповний: рядків {n}, очікувано {expected}")
    if batch:
        yield batch


def check_backup(path: Path) -> int:
    return sum(len(b) for b in read_backup(path))
