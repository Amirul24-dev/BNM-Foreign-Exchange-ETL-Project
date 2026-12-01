"""Daily BNM exchange-rate pipeline. Runs 21:30 Asia/Kuala_Lumpur.

init_schema -> extract (5y window, parquet snapshot) -> load_raw -> transform_load (marts)
Idempotent: every load is an upsert, so re-running a day never duplicates rows.
"""
from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pandas as pd
import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.etl import bnm_etl as etl

TZ = pendulum.timezone("Asia/Kuala_Lumpur")
SCHEMA_SQL = Path("/opt/airflow/include/sql/01_schema.sql")
RAW_DIR = Path("/opt/airflow/data/raw")
CONN_ID = "warehouse_pg"


@dag(
    dag_id="bnm_fx_daily",
    schedule="30 21 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz=TZ),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["bnm", "fx", "etl"],
)
def bnm_fx_daily():
    @task
    def init_schema() -> None:
        conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
        with conn, conn.cursor() as cur:
            cur.execute(SCHEMA_SQL.read_text())

    @task
    def extract(data_interval_end=None) -> str:
        run_day = data_interval_end.in_timezone(TZ).format("YYYY-MM-DD")
        df = etl.filter_window(etl.extract())
        path = RAW_DIR / f"dt={run_day}" / "bnm_fx.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(path, index=False)
        print(f"extracted {len(df)} rows -> {path}")
        return str(path)

    @task
    def load_raw(path: str) -> int:
        df = pd.read_parquet(path)
        conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
        n = etl.load_raw(conn, df)
        print(f"raw upserted: {n} rows")
        return n

    @task
    def transform_load(path: str) -> dict:
        long = etl.to_long(pd.read_parquet(path))
        etl.quality_checks(long)
        conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
        counts = etl.upsert_facts(conn, long)
        print(f"mart upserted: {counts}")
        return counts

    schema = init_schema()
    path = extract()
    schema >> path
    raw = load_raw(path)
    raw >> transform_load(path)   # marts only after raw succeeded


bnm_fx_daily()
