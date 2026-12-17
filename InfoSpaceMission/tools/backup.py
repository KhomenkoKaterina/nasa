"""Резервна копія місій і відновлення з неї. Докладно: docs/resilience.md.

    docker compose exec app python -m tools.backup create [--keep 5]
    docker compose exec app python -m tools.backup check   [файл]
    docker compose run --rm app python -m tools.backup restore [файл]

Без імені файлу береться найновіша копія. Копії лежать у теці backups/ на вашому комп'ютері, а не
в томах Docker. Відновлення лише додає рядки, яких бракує: наявні не змінює і нічого не видаляє.
"""
import argparse
import asyncio
import os
import sys
import time
from datetime import datetime
from pathlib import Path

from adapters.outbound.backup_file import BackupError, check_backup, read_backup, write_backup

PATTERN = "missions-*.jsonl.gz"


async def create(store, directory: Path, keep: int) -> Path:
    path = directory / f"missions-{datetime.now():%Y%m%d-%H%M%S}.jsonl.gz"
    started = time.monotonic()
    rows = await write_backup(path, store.read_batches(1000))
    check_backup(path)   # перечитати: копія, яку не можна прочитати, — не копія
    print(f"Створено й перевірено {path}: {rows} рядків, {path.stat().st_size / 2**20:.1f} МБ, "
          f"{time.monotonic() - started:.0f} с")
    if keep > 0:
        for old in sorted(directory.glob(PATTERN))[:-keep]:
            old.unlink()
            print(f"Видалено стару копію {old.name}")
    return path


async def restore(store, path: Path) -> None:
    total = check_backup(path)   # увесь файл цілий? — лише тоді чіпаємо БД
    await store.prepare()
    before = await store.count()
    for rows in read_backup(path):
        await store.write_rows(rows)
    after = await store.count()
    print(f"Відновлено з {path}: у копії {total}, було в БД {before}, стало {after} (додано {after - before})")


def _newest(directory: Path) -> Path:
    files = sorted(directory.glob(PATTERN))
    if not files:
        raise BackupError(f"У теці {directory} немає копій")
    return files[-1]


async def _run(a) -> None:
    path = Path(a.file) if getattr(a, "file", None) else None
    if a.cmd == "check":
        path = path or _newest(a.dir)
        print(f"{path}: файл цілий, {check_backup(path)} рядків")
        return
    url = os.getenv("DATABASE_URL")
    if not url:
        raise BackupError("Не задано DATABASE_URL (запускайте в контейнері app)")
    from adapters.outbound.sql_row_store import SqlRowStore, parse_url
    store = SqlRowStore(parse_url(url).render_as_string(hide_password=False), hosts=os.getenv("YB_HOSTS"))
    try:
        if a.cmd == "create":
            await create(store, a.dir, a.keep)
        else:
            await restore(store, path or _newest(a.dir))
    finally:
        await store.close()


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m tools.backup", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dir", type=Path, default=Path(os.getenv("BACKUP_DIR", "backups")))
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("create", help="створити копію")
    c.add_argument("--keep", type=int, default=0, help="лишити N найновіших копій (типово — усі)")
    for name, text in (("check", "перевірити, що файл цілий"), ("restore", "дописати в БД рядки з копії")):
        sub.add_parser(name, help=text).add_argument("file", nargs="?")
    a = p.parse_args(argv)
    try:
        asyncio.run(_run(a))
    except Exception as e:  # noqa: BLE001 — консольна команда: коротка причина замість трасування
        print(f"Помилка: {type(e).__name__}: {str(e)[:500]}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
