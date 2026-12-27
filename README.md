# DE-6: Оркестрация курсов валют ЦБ РФ в Apache Airflow

## Запуск
1. Выделите Docker Desktop не менее 4 ГБ RAM.
2. Запустите сервисы: `docker compose up -d`.
3. Создайте отдельную БД `cbr_data` и примените `sql/init.sql`.
4. Создайте Airflow Connection `cbr_postgres_conn` на БД `cbr_data`.

## Почему выбрано время `0 10 * * *`
Официальные курсы ЦБ РФ публикуются ежедневно; запуск в 10:00 снижает риск пустого ответа и даёт запас времени на повторы при сбоях.

## Backfill за 90 дней
```bash
docker compose exec airflow-scheduler airflow dags backfill cbr_rates_daily -s 2026-09-28 -e 2026-12-27
```
Ограничение одновременных запусков: `max_active_runs=3`.

## Тесты
```bash
PYTHONPATH=. pytest -v
```
