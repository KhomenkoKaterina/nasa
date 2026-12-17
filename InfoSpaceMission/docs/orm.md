# ORM (п. 17)

ORM (object-relational mapping) — прошарок, який перетворює об'єкти Python на рядки таблиць і навпаки.
Використовуємо **SQLAlchemy 2 (async)**. Моделі — `adapters/outbound/orm_models.py`.

## Моделі та зв'язки

```mermaid
erDiagram
    agencies ||--o{ missions : "agency_id"
    celestial_bodies ||--o{ missions : "celestial_body_id"
    missions {
        string id PK
        string name
        string type
        string status
        string agency_id
        string celestial_body_id
        int launch_year
        text description
        text report
        datetime created_at
    }
    agencies {
        string id PK
        string name
        string country
    }
    celestial_bodies {
        string id PK
        string name
        string kind
    }
```

| Можливість ORM | Де використано |
|---|---|
| Опис таблиць класами | `MissionRow`, `AgencyRow`, `CelestialBodyRow` |
| Створення таблиць із моделей | `Base.metadata.create_all` у `init_schema` |
| Сесія і транзакція | `async_sessionmaker`, `session.begin()` |
| Додавання об'єктів | `add_all` у `save_many` |
| Вставити або оновити | `merge` для довідників у `init_schema` |
| Пошук за ключем, умови, сортування | `session.get`, `select(MissionRow).where(…).order_by(…)` |
| Зв'язки між об'єктами | `relationship`: `mission.agency`, `mission.celestial_body` |
| Завантаження зв'язків без N+1 | `selectinload` у `find_details` |

ORM-моделі не виходять за межі адаптера: сервіси працюють з DTO (`to_dto`, `to_details`), тож гексагональна
архітектура зберігається, і ORM можна замінити, не змінюючи `application/`.

## Чому не все через ORM

- **Масовий запис генератора** — `COPY`: створювати об'єкт на кожен із мільйонів рядків значно повільніше.
- **Команди Citus, `VACUUM`, map-reduce по воркерах** — в ORM для них немає відповідників.

## Чому немає FOREIGN KEY

Citus не підтримує зовнішній ключ із розподіленої таблиці (`missions`) на звичайну, а перевірка ключа для кожного рядка
сповільнила б масовий запис. (Ключ можливий на *довідкову* таблицю Citus, reference table, але ціна для запису та сама.)
Тому зв'язок описано в ORM, а не в БД. Наслідок: цілісність гарантує не БД — місія
з невідомим агентством збережеться, і картка покаже лише його код. Порівняння чутливе до регістру (`mars`, не `Mars`).

## Як показати

1. Відкрити картку місії: замість `NASA` і `mars` видно повну назву агентства, країну, назву й вид тіла.
2. `GET /api/missions/{id}/details` (Swagger: http://localhost:8000/docs).
3. Таблиці в БД:
   ```bash
   docker compose exec citus-coordinator psql -U space -c "SELECT * FROM agencies"
   ```
4. Тести: `docker compose exec app python -m pytest tests/test_orm.py`.
