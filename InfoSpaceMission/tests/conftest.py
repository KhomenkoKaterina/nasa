"""Тести ніколи не працюють зі справжньою БД.

У контейнері app задано DATABASE_URL, ES_URL тощо, і create_app() підхопив би їх, а серед тестів є
повне видалення даних. Тому змінні прибираються ще до імпорту застосунку: тести йдуть на адаптерах у пам'яті.
"""
import os

for _name in ("DATABASE_URL", "TARGET_DATABASE_URL", "YB_HOSTS", "ES_URL", "REDIS_URL",
              "SPOOL_DIR", "BENCHMARK_FILE", "BACKUP_DIR", "TOPOLOGY_NAME"):
    os.environ.pop(_name, None)
