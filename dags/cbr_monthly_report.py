from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.external_task import ExternalTaskSensor

POSTGRES_CONN_ID = "cbr_postgres_conn"


def build_monthly_report(**context) -> None:
    month_start = context["data_interval_start"].date().replace(day=1)
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    hook.run(
        '''
        WITH target_month AS (
            SELECT
                date_trunc('month', %s::date)::date AS m_start,
                (date_trunc('month', %s::date) + interval '1 month')::date AS m_end
        ),
        unpivoted AS (
            SELECT m.m_start, 'USD' AS char_code, d.usd AS val
            FROM mart_rates d CROSS JOIN target_month m
            WHERE d.day >= m.m_start AND d.day < m.m_end AND d.usd IS NOT NULL
            UNION ALL
            SELECT m.m_start, 'EUR', d.eur
            FROM mart_rates d CROSS JOIN target_month m
            WHERE d.day >= m.m_start AND d.day < m.m_end AND d.eur IS NOT NULL
            UNION ALL
            SELECT m.m_start, 'CNY', d.cny
            FROM mart_rates d CROSS JOIN target_month m
            WHERE d.day >= m.m_start AND d.day < m.m_end AND d.cny IS NOT NULL
        ),
        agg AS (
            SELECT
                m_start AS month_start,
                char_code,
                AVG(val) AS avg_rate,
                MIN(val) AS min_rate,
                MAX(val) AS max_rate
            FROM unpivoted
            GROUP BY m_start, char_code
        )
        INSERT INTO monthly_cbr_report (month_start, char_code, avg_rate, min_rate, max_rate, updated_at)
        SELECT month_start, char_code, avg_rate, min_rate, max_rate, NOW()
        FROM agg
        ON CONFLICT (month_start, char_code) DO UPDATE SET
            avg_rate = EXCLUDED.avg_rate,
            min_rate = EXCLUDED.min_rate,
            max_rate = EXCLUDED.max_rate,
            updated_at = NOW();
        ''',
        parameters=(month_start, month_start),
    )


with DAG(
    dag_id="cbr_monthly_report",
    description="Monthly summary report over mart_rates",
    start_date=datetime(2026, 10, 1),
    schedule="0 12 1 * *",
    catchup=False,
    tags=["cbr", "report", "de-6"],
) as dag:
    wait_daily = ExternalTaskSensor(
        task_id="wait_for_daily_dag",
        external_dag_id="cbr_rates_daily",
        external_task_id="refresh_mart",
        poke_interval=60,
        timeout=3600,
        mode="reschedule",
    )
    report = PythonOperator(task_id="build_monthly_report", python_callable=build_monthly_report)
    wait_daily >> report
