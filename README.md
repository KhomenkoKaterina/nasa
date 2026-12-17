# InfoSpaceMission

Інформаційна система про космічні місії (FastAPI, гексагональна архітектура).
Топологія БД, ключ шардування, map-reduce, пошук і кеш — у [docs/db_topology.md](docs/db_topology.md).
Навантажувальне тестування, видалення даних і відключення шарда без втрати даних — у
[docs/load_testing.md](docs/load_testing.md); 
відмови, гарантії й резервні копії — [docs/resilience.md](docs/resilience.md);
перенесення в іншу БД або на інший сервер — [docs/migration.md](docs/migration.md);
ORM-моделі та зв'язки — [docs/orm.md](docs/orm.md).

## Сховища

| Сховище | Роль | Адаптер |
|---|---|---|
| **YugabyteDB** | Основне сховище; 3 вузли, RF=3, рядки діляться на tablets за хешем `id` | `adapters/outbound/sql_mission_repository.py`, `yb_cluster.py`, `yb_sharding_adapter.py` |
| **Elasticsearch** | Повнотекстовий пошук (`english`-аналізатор, підсвічування), схожі місії (п. 15) | `adapters/outbound/elasticsearch_adapter.py` |
| **Redis** | Кеш пошуку `search:<hash>` і рекомендацій (TTL 5 хв), останні запити (п. 15) | `adapters/outbound/redis_adapter.py` |

Запис: `POST /api/missions` → YugabyteDB → індексація в Elasticsearch.
Пошук: Redis → (промах) → Elasticsearch → запис у Redis.
Map-reduce (п. 14): map — запит до кластера, reduce — у Python, далі перевірка повторним запитом.

Без змінних `DATABASE_URL` / `YB_HOSTS` / `ES_URL` / `REDIS_URL` застосунок використовує адаптери
в пам'яті та імітацію кластера на 3 вузли (`adapters/outbound/in_memory_*.py`) — для тестів і розробки без Docker.

## Запуск

```bash
docker compose up --build      # UI та API: http://localhost:8000, Swagger: /docs
```

Схема таблиці змінилася (перехід на YugabyteDB), тож якщо раніше запускали старий
`docker-compose.yml`, видаліть старі томи: `docker compose down -v`.

Локально без Docker:

```bash
pip install -r requirements.txt
python app.py
pytest
```

## Навантаження й відмовостійкість

| Що | Де |
|---|---|
| Генератор: N рядків/с, «максимум», пауза, пачки через `COPY`, паралельні записувачі | вкладка «Навантаження», `PUT /api/generator` |
| Швидкість запису в часі, час пачки, розмір БД, CSV | «Навантаження» → графіки, `GET /api/metrics`, `/api/metrics.csv` |
| Заміри фіксованої тривалості, порівняння топологій | «Навантаження» → «Заміри», `/api/benchmarks` |
| 1 вузол vs 3 вузли | `docker compose -f docker-compose.single.yml up --build` |
| Часткове / повне видалення, VACUUM | «Навантаження» → «Видалення даних», `python -m tools.data_admin` |
| Відключення шарда без втрати даних | вкладка «Відмовостійкість», `./scripts/outage_demo.sh yb-2 60 2000` |
| Резервна копія та відновлення | `python -m tools.backup create`, `check`, `restore` |
| Бонус: UPDATE/DELETE під навантаженням | «Генератор» → «Бонус» |
| Міграція в іншу БД / на інший сервер | `python -m tools.migrate --target <адреса>` |

Документи в `docs/` ще описують попередню версію на Citus.

## API

- `GET  /api/missions?body=&type=&status=&year_from=&year_to=&limit=&offset=` — фільтри (SQL)
- `GET  /api/missions/{id}` — картка місії; `/api/missions/{id}/details` — разом з агентством і тілом (зв'язки ORM)
- `POST /api/missions` — створити місію
- `GET  /api/search?q=...` (+ ті самі фільтри) — пошук з підсвічуванням, `cache: HIT|MISS`, `took_ms`
- `GET  /api/search/sync`, `POST /api/search/reindex` — скільки місій чекає доіндексації; повна перебудова індексу
- `GET  /api/search/recent?limit=20` — останні запити зі статусом «Знайдено» / «Пусто»
- `GET  /api/missions/{id}/recommendations?limit=5` — схожі місії (Elasticsearch + Redis)
- `GET  /api/sharding/distribution` — розподіл рядків по шардах і вузлах
- `GET  /api/sharding/explain?body=mars` — план: один шард vs усі
- `GET  /api/mapreduce/decades`, `GET /api/mapreduce/terms` — власний map-reduce по шардах
- `GET  /api/stats`, `POST /api/stats/recount` — рядків у БД (лічильник / точний count), швидкість, розмір
- `GET/PUT /api/generator` — стан і налаштування генератора (швидкість, максимум, пауза, модифікації)
- `GET  /api/metrics?since=`, `GET /api/metrics.csv` — часовий ряд швидкості запису
- `GET/POST /api/benchmarks`, `GET /api/benchmarks/current`, `POST /api/benchmarks/stop`, `DELETE /api/benchmarks/{id}`
- `GET  /api/data/preview?<фільтри>`, `DELETE /api/data?<фільтри>`, `DELETE /api/data/all?confirm=yes`,
  `POST /api/data/vacuum?full=`, `DELETE /api/missions/{id}` — видалення
- `GET  /api/cluster/health`, `GET /api/cluster/events`, `POST /api/resilience/snapshot`, `POST /api/resilience/check`
- `GET/POST /api/sharding/rebalance` — ребалансування шардів (після додавання вузла)
