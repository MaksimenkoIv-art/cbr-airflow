from __future__ import annotations

from datetime import date, datetime, timedelta
import logging
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pathlib import Path as _Path
import sys as _sys

_PROJECT_ROOT = _Path(__file__).resolve().parents[1]
if str(_PROJECT_ROOT) not in _sys.path:
    _sys.path.insert(0, str(_PROJECT_ROOT))

from src.cbr_parser import fetch_cbr_xml, parse_cbr_xml, validate_rates

POSTGRES_CONN_ID = "cbr_postgres_conn"
logger = logging.getLogger(__name__)


def on_failure_callback(context: dict[str, Any]) -> None:
    ti = context.get("task_instance")
    dag_id = context.get("dag").dag_id if context.get("dag") else "unknown"
    task_id = ti.task_id if ti else "unknown"
    ds = context.get("ds", "unknown")
    exc = context.get("exception")
    logger.error(
        "AIRFLOW ALERT | DAG=%s | task=%s | ds=%s | error=%s",
        dag_id,
        task_id,
        ds,
        exc,
    )


def extract_task(**context: Any) -> str:
    ds_str = context["ds"]
    req_date = date.fromisoformat(ds_str)
    xml_text = fetch_cbr_xml(req_date)
    response_date, _ = parse_cbr_xml(xml_text, fallback_date=req_date)

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    hook.run(
        '''
        INSERT INTO raw_cbr (request_date, response_date, xml, loaded_at)
        VALUES (%s, %s, %s, NOW())
        ON CONFLICT (request_date) DO UPDATE SET
            response_date = EXCLUDED.response_date,
            xml = EXCLUDED.xml,
            loaded_at = NOW();
        ''',
        parameters=(req_date, response_date, xml_text),
    )
    context["ti"].xcom_push(key="raw_xml", value=xml_text)
    return ds_str


def parse_task(**context: Any) -> list[dict[str, Any]]:
    req_date = date.fromisoformat(context["ds"])
    xml_text = context["ti"].xcom_pull(task_ids="extract", key="raw_xml")
    if not xml_text:
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        row = hook.get_first("SELECT xml FROM raw_cbr WHERE request_date = %s", parameters=(req_date,))
        if not row:
            raise RuntimeError(f"No raw XML found for {req_date}")
        xml_text = row[0]

    _, rows = parse_cbr_xml(xml_text, fallback_date=req_date)
    return rows


def validate_task(**context: Any) -> None:
    req_date = date.fromisoformat(context["ds"])
    rows = context["ti"].xcom_pull(task_ids="parse")
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    prev = hook.get_first(
        '''
        SELECT value_per_unit
        FROM rates
        WHERE char_code = 'USD' AND rate_date < %s
        ORDER BY rate_date DESC
        LIMIT 1
        ''',
        parameters=(req_date,),
    )
    prev_usd = float(prev[0]) if prev else None
    validate_rates(rows, prev_usd_per_unit=prev_usd)


def load_task(**context: Any) -> None:
    rows = context["ti"].xcom_pull(task_ids="parse")
    if not rows:
        raise ValueError("No parsed rates to load")

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    sql = '''
        INSERT INTO rates (rate_date, char_code, name, nominal, value, value_per_unit)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (rate_date, char_code) DO UPDATE SET
            name = EXCLUDED.name,
            nominal = EXCLUDED.nominal,
            value = EXCLUDED.value,
            value_per_unit = EXCLUDED.value_per_unit;
    '''
    conn = hook.get_conn()
    with conn, conn.cursor() as cur:
        for r in rows:
            cur.execute(
                sql,
                (
                    date.fromisoformat(r["rate_date"]),
                    r["char_code"],
                    r["name"],
                    int(r["nominal"]),
                    float(r["value"]),
                    float(r["value_per_unit"]),
                ),
            )


def refresh_mart_task(**context: Any) -> None:
    target_day = date.fromisoformat(context["ds"])
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    hook.run(
        '''
        WITH bounds AS (
            SELECT
                COALESCE((SELECT MIN(rate_date) FROM rates), %s::date) AS min_d,
                GREATEST(COALESCE((SELECT MAX(rate_date) FROM rates), %s::date), %s::date) AS max_d
        ),
        calendar AS (
            SELECT generate_series(min_d, max_d, interval '1 day')::date AS day
            FROM bounds
        ),
        daily_raw AS (
            SELECT
                c.day,
                MAX(r.value_per_unit) FILTER (WHERE r.char_code = 'USD') AS usd_raw,
                MAX(r.value_per_unit) FILTER (WHERE r.char_code = 'EUR') AS eur_raw,
                MAX(r.value_per_unit) FILTER (WHERE r.char_code = 'CNY') AS cny_raw
            FROM calendar c
            LEFT JOIN rates r ON r.rate_date = c.day
            GROUP BY c.day
        ),
        filled AS (
            SELECT
                day,
                (ARRAY_REMOVE(ARRAY_AGG(usd_raw) OVER (ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), NULL))[
                    CARDINALITY(ARRAY_REMOVE(ARRAY_AGG(usd_raw) OVER (ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), NULL))
                ] AS usd,
                (ARRAY_REMOVE(ARRAY_AGG(eur_raw) OVER (ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), NULL))[
                    CARDINALITY(ARRAY_REMOVE(ARRAY_AGG(eur_raw) OVER (ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), NULL))
                ] AS eur,
                (ARRAY_REMOVE(ARRAY_AGG(cny_raw) OVER (ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), NULL))[
                    CARDINALITY(ARRAY_REMOVE(ARRAY_AGG(cny_raw) OVER (ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), NULL))
                ] AS cny,
                (usd_raw IS NULL) AS is_filled
            FROM daily_raw
        ),
        calc AS (
            SELECT
                day,
                usd,
                eur,
                cny,
                CASE
                    WHEN LAG(usd, 1) OVER (ORDER BY day) IS NOT NULL AND LAG(usd, 1) OVER (ORDER BY day) <> 0
                    THEN ((usd - LAG(usd, 1) OVER (ORDER BY day)) / LAG(usd, 1) OVER (ORDER BY day)) * 100.0
                END AS usd_change_day_pct,
                CASE
                    WHEN LAG(usd, 7) OVER (ORDER BY day) IS NOT NULL AND LAG(usd, 7) OVER (ORDER BY day) <> 0
                    THEN ((usd - LAG(usd, 7) OVER (ORDER BY day)) / LAG(usd, 7) OVER (ORDER BY day)) * 100.0
                END AS usd_change_week_pct,
                is_filled
            FROM filled
        )
        INSERT INTO mart_rates (
            day, usd, eur, cny, usd_change_day_pct, usd_change_week_pct, is_filled
        )
        SELECT
            day, usd, eur, cny, usd_change_day_pct, usd_change_week_pct, is_filled
        FROM calc
        ON CONFLICT (day) DO UPDATE SET
            usd = EXCLUDED.usd,
            eur = EXCLUDED.eur,
            cny = EXCLUDED.cny,
            usd_change_day_pct = EXCLUDED.usd_change_day_pct,
            usd_change_week_pct = EXCLUDED.usd_change_week_pct,
            is_filled = EXCLUDED.is_filled;
        ''',
        parameters=(target_day, target_day, target_day),
    )


default_args = {
    "owner": "de-student",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure_callback,
}

with DAG(
    dag_id="cbr_rates_daily",
    description="Daily ETL for CBR currency rates into PostgreSQL and mart_rates",
    start_date=datetime(2026, 9, 25),
    schedule="0 10 * * *",
    catchup=False,
    max_active_runs=3,
    default_args=default_args,
    tags=["cbr", "fx", "de-6"],
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=extract_task)
    parse = PythonOperator(task_id="parse", python_callable=parse_task)
    validate = PythonOperator(task_id="validate", python_callable=validate_task)
    load = PythonOperator(task_id="load", python_callable=load_task)
    refresh_mart = PythonOperator(task_id="refresh_mart", python_callable=refresh_mart_task)

    extract >> parse >> validate >> load >> refresh_mart
