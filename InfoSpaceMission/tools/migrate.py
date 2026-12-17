"""Перенесення місій в іншу БД або на інший сервер. Докладно: docs/migration.md.

    python -m tools.migrate --target postgresql://space:space@192.168.1.50:5432/space
    python -m tools.migrate --target sqlite:////app/logs/missions.db
    python -m tools.migrate --target … --resume        # продовжити перерване
    python -m tools.migrate --target … --verify-only   # лише порівняти джерело й ціль

Джерело — --source або DATABASE_URL (у контейнері app уже задано). Ціль можна передати і змінною
TARGET_DATABASE_URL, щоб пароль не лишався в історії команд. Перед запуском зупиніть генератор.
Код завершення: 0 — усе збіглося, 1 — помилка або розбіжність, 2 — неправильні параметри.
"""
import argparse
import asyncio
import os
import sys
import time


def _batch(value: str) -> int:
    n = int(value)
    if not 1 <= n <= 10_000:
        raise argparse.ArgumentTypeError("від 1 до 10000")
    return n


def _progress():
    started, stage_now = time.monotonic(), None

    def show(stage: str, done: int, total: int) -> None:
        nonlocal started, stage_now
        if stage != stage_now:
            if stage_now:
                print()
            started, stage_now = time.monotonic(), stage
        print(f"\r{stage}: {done} з {total} рядків, {time.monotonic() - started:.0f} с", end="", flush=True)
    return show


async def _run(a, source_url, target_url) -> int:
    from adapters.outbound.sql_row_store import SqlRowStore
    from application.migration_service import MigrationService, TargetNotEmptyError

    def connect(url, hosts=None):
        return SqlRowStore(url.render_as_string(hide_password=False), hosts=hosts)

    # YB_HOSTS описує лише кластер із DATABASE_URL — ціль завжди підключається за своєю адресою
    source = connect(source_url, os.getenv("YB_HOSTS") if a.source == os.getenv("DATABASE_URL") else None)
    target = connect(target_url)
    service = MigrationService(source, target, _progress())
    try:
        if not a.verify_only:
            await service.copy(a.batch_size, resume=a.resume)
        rep = await service.verify(a.batch_size)
    except TargetNotEmptyError as e:
        print(f"{e}. Щоб продовжити перерване перенесення, додайте --resume; інакше очистіть ціль.", file=sys.stderr)
        return 1
    except Exception as e:  # noqa: BLE001 — консольна команда: коротка причина замість трасування
        print(f"\nПомилка: {type(e).__name__}: {str(e)[:500]}\n"
              f"Джерело не змінено. Після виправлення запустіть ще раз із --resume.", file=sys.stderr)
        return 1
    finally:
        await source.close()
        await target.close()
    print(f"\nДжерело: {rep.source_rows} · ціль: {rep.target_rows} · бракує: {rep.missing} · "
          f"відрізняються: {rep.different} · зайві: {rep.extra}")
    if rep.examples:
        print("Приклади id:", ", ".join(rep.examples))
    print("OK — усі рядки однакові" if rep.ok else "РОЗБІЖНІСТЬ — чи зупинено генератор? (docs/migration.md)")
    return 0 if rep.ok else 1


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m tools.migrate", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--source", default=os.getenv("DATABASE_URL"), help="звідки (типово DATABASE_URL)")
    p.add_argument("--target", default=os.getenv("TARGET_DATABASE_URL"), help="куди (або TARGET_DATABASE_URL)")
    p.add_argument("--batch-size", type=_batch, default=1000, help="рядків у пачці, 1–10000")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--resume", action="store_true", help="дозволити непорожню ціль і дописати, чого бракує")
    mode.add_argument("--verify-only", action="store_true", help="нічого не писати, лише порівняти")
    a = p.parse_args(argv)
    if not a.source or not a.target:
        p.error("потрібні і джерело (--source / DATABASE_URL), і ціль (--target / TARGET_DATABASE_URL)")

    from adapters.outbound.sql_row_store import parse_url
    try:
        source, target = parse_url(a.source), parse_url(a.target)
    except Exception as e:  # noqa: BLE001 — ValueError або помилка розбору адреси
        p.error(str(e))
    if source == target:
        p.error("джерело і ціль — та сама БД")
    print(f"Звідки: {source.render_as_string()}\nКуди:   {target.render_as_string()}")   # пароль приховано
    return asyncio.run(_run(a, source, target))


if __name__ == "__main__":
    sys.exit(main())
