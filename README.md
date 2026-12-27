# DE-6: Оркестрация курсов валют ЦБ РФ в Apache Airflow

Пайплайн на Apache Airflow для ежедневной загрузки, нормализации и агрегации курсов валют ЦБ РФ (`USD`, `EUR`, `CNY`) в PostgreSQL, формирования ежемесячного отчёта и выгрузки витрины за 30 дней.

## Состав репозитория

- `dags/cbr_rates_daily.py` — ежедневный DAG (`extract -> parse -> validate -> load -> refresh_mart`).
- `dags/cbr_monthly_report.py` — ежемесячный отчёт с ожиданием дневного DAG через `ExternalTaskSensor`.
- `sql/init.sql` — инициализация таблиц и витрин (`raw_cbr`, `rates`, `mart_rates`, `monthly_cbr_report`).
- `src/cbr_parser.py` — парсер и валидатор XML-ответов ЦБ РФ.
- `tests/test_cbr_parser.py` — модульные тесты парсера.
- `docker-compose.yml` и `Dockerfile` — окружение Airflow и PostgreSQL.
- `mart_rates_30d.txt` — выгрузка витрины `mart_rates` за последние 30 дней.
- `screenshots/` — скриншоты из Airflow UI (успешные запуски, ретраи, `Graph`, `Event Log`, `Details`).

## Запуск

1. Выделите Docker Desktop не менее 4 ГБ RAM.
2. Запустите сервисы: `docker compose up -d`.
3. Создайте отдельную БД `cbr_data` и примените `sql/init.sql`.
4. Создайте Airflow Connection `cbr_postgres_conn` на БД `cbr_data`.

## Почему выбрано время `0 10 * * *`

Официальные курсы ЦБ РФ публикуются ежедневно; запуск в 10:00 снижает риск пустого ответа и даёт запас времени на повторы при сбоях.

## Второй DAG: `cbr_monthly_report`

Запускается 1-го числа каждого месяца в 12:00 (`0 12 1 * *`). Через `ExternalTaskSensor` дожидается завершения `cbr_rates_daily` (`refresh_mart`), после чего агрегирует данные за прошлый месяц (`avg_rate`, `min_rate`, `max_rate` по `USD`, `EUR`, `CNY`) в таблицу `monthly_cbr_report` с upsert по `(month_start, char_code)`.

## Backfill за 90 дней

    docker compose exec airflow-scheduler airflow dags backfill cbr_rates_daily -s 2026-09-28 -e 2026-12-27

Ограничение одновременных запусков: `max_active_runs=3`.

## Тесты

    PYTHONPATH=. pytest -v

## Проверка данных в PostgreSQL

    SELECT 'raw_cbr' AS tbl, COUNT(*) FROM raw_cbr
    UNION ALL SELECT 'rates', COUNT(*) FROM rates
    UNION ALL SELECT 'mart_rates', COUNT(*) FROM mart_rates
    UNION ALL SELECT 'monthly_cbr_report', COUNT(*) FROM monthly_cbr_report;
