# Перенесення в іншу БД або на інший сервер

Команда `python -m tools.migrate` копіює таблицю `missions` з однієї БД в іншу й порівнює кожен рядок.

| Куди | Адреса цілі |
|---|---|
| Інший сервер PostgreSQL / Citus | `postgresql://space:space@192.168.1.50:5432/space` |
| Інша база на тому самому сервері | `postgresql://space:space@citus-coordinator:5432/space2` |
| Інша СУБД (SQLite, файл) | `sqlite:////app/logs/missions.db` (файл з'явиться в теці `logs/`) |

Переносити можна в обидва боки (`--source` і `--target`). Переносяться всі поля, разом з `id` і `created_at`.
Elasticsearch і Redis не переносяться: це похідні дані. Порожній індекс застосунок заповнить з БД під час старту.

## Кроки: інший сервер

**1. Новий сервер (Б).** Запустити лише БД, без `app`: інакше застосунок одразу додасть свої початкові місії.
```bash
docker compose up -d citus-coordinator citus-worker-1 citus-worker-2 citus-worker-3
```

**2. Старий сервер (А).** Зупинити запис і перенести. Не додавайте й не видаляйте місії, поки команда працює.
```bash
docker compose up -d --build app      # образ має містити tools/migrate.py
docker compose exec app python -m tools.data_admin generator --pause
# дочекатися, поки «у буфері» в шапці сайту стане 0, і лише тоді:
docker compose exec app python -m tools.migrate --target postgresql://space:space@<IP_Б>:5432/space
```

**3. Перемкнутися.** Є два варіанти:
- запустити застосунок на сервері Б: `docker compose up -d --build`. Таблицю по шардах він розподілить сам;
- лишити застосунок на А, а БД узяти з Б. Створити поруч із `docker-compose.yml` файл `.env` (у Git не потрапляє)
  і виконати `docker compose up -d app`:
  ```
  DATABASE_URL=postgresql+asyncpg://space:space@<IP_Б>:5432/space
  CITUS_WORKERS=
  ```
  Порожнє `CITUS_WORKERS` — звичайний режим без вкладки «Шардінг»: воркери Б ззовні недоступні. Щоб повернутися
  до старої БД, видаліть ці рядки й повторіть команду.

## Кроки: інша СУБД (швидка демонстрація)

```bash
docker compose exec app python -m tools.data_admin generator --pause
docker compose exec app python -m tools.migrate --target sqlite:////app/logs/missions.db
```
Щоб застосунок працював на SQLite, у `.env`: `DATABASE_URL=sqlite+aiosqlite:////app/logs/missions.db` і `CITUS_WORKERS=`.

## Якщо щось пішло не так

| Ситуація | Що робити |
|---|---|
| Зв'язок обірвався | Та сама команда з `--resume`: наявні рядки пропускаються |
| «У цільовій БД вже є N рядків» | Це захист від змішування даних. Очистити ціль або, якщо це перерване перенесення, `--resume` |
| `бракує` > 0 | Під час перенесення йшов запис. Зупинити генератор і повторити з `--resume` |
| `відрізняються` > 0 | Рядки змінилися в джерелі після копіювання. `--resume` їх не перезаписує: очистити ціль і перенести заново |
| `зайві` > 0 | У цілі є рядки, яких немає в джерелі (напр. там уже запускали `app`, або їх видалили в джерелі) |

Джерело лише читається, тож невдале перенесення його не псує.

## Обмеження

- Запис на час перенесення треба зупинити (перенесення без простою потребувало б логічної реплікації).
- Підтримуються PostgreSQL (зокрема Citus) і SQLite. Для нової СУБД потрібен адаптер порту `RowStorePort`;
  сама логіка перенесення (`application/migration_service.py`) не зміниться.
