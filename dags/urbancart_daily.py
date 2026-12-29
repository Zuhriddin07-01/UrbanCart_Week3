"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report.

Tasks:   [wait_for_sales, create_tables] >> load_sales >> check_quality >> build_daily_summary >> write_report
"""
from __future__ import annotations

import datetime as dt

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, Variable, task

TIMEZONE = "Asia/Tashkent"


def _business_date(context) -> dt.date:
    """The run at 06:00 on 6 December loads business day 5 December."""
    logical = context.get("logical_date") or context["dag_run"].run_after
    return pendulum.instance(logical).in_timezone(TIMEZONE).date() - dt.timedelta(days=1)


def _landing_dir() -> str:
    return Variable.get("urbancart_landing_dir", default="/opt/airflow/data/landing")


def _connect():
    """A connection to the warehouse, from the Airflow connection (no passwords in code)."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id="urbancart_dw").get_conn()


def _sales_ready(**context) -> bool:
    from urbancart import files

    min_share = float(Variable.get("urbancart_min_store_share", default="0.8"))
    return files.sales_ready(_landing_dir(), _business_date(context), min_share)


with DAG(
    dag_id="urbancart_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 2, tz=TIMEZONE),
    end_date=pendulum.datetime(2026, 12, 15, 6, tz=TIMEZONE),
    catchup=True,
    max_active_runs=1,
    default_args={"owner": "data-team", "retries": 2, "retry_delay": dt.timedelta(minutes=5)},
    tags=["urbancart"],
) as dag:

    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=_sales_ready,
        mode="reschedule",                 # frees the worker slot between checks
        poke_interval=10 * 60,
        timeout=3 * 60 * 60,
    )

    @task
    def create_tables():
        from urbancart import warehouse

        conn = _connect()
        try:
            warehouse.create_tables(conn)
        finally:
            conn.close()

    @task
    def load_sales(**context):
        from urbancart import files, transform, warehouse

        day = _business_date(context)
        landing = _landing_dir()
        expected = set(files.expected_stores(landing, day))
        catalog = transform.load_catalog(landing)
        batches = {store: transform.read_sales_file(path, day, catalog)
                   for store, path in files.list_sales_files(landing, day).items()
                   if store in expected}
        conn = _connect()
        try:
            warehouse.load_sales(conn, day, batches)
        finally:
            conn.close()
        # only a small summary goes to XCom, never the rows
        return {"business_date": day.isoformat(), "stores": len(batches),
                "rows_loaded": sum(len(b.rows) for b in batches.values())}

    @task
    def check_quality(**context):
        from urbancart import warehouse

        day = _business_date(context)
        max_rate = float(Variable.get("urbancart_max_reject_rate", default="0.05"))
        conn = _connect()
        try:
            problems = warehouse.check_quality(conn, day, max_rate)
        finally:
            conn.close()
        if problems:
            # retrying can't fix bad data, so fail at once
            raise AirflowFailException(f"Quality gate failed for {day}: {', '.join(problems)}")

    @task
    def build_daily_summary(**context):
        from urbancart import warehouse

        conn = _connect()
        try:
            warehouse.build_daily_summary(conn, _business_date(context))
        finally:
            conn.close()

    @task
    def write_report(**context):
        import json
        from pathlib import Path

        from urbancart import files, report

        day = _business_date(context)
        landing = _landing_dir()
        conn = _connect()
        try:
            data = report.build_report(conn, day, files.expected_stores(landing, day),
                                       files.list_sales_files(landing, day))
        finally:
            conn.close()
        reports = Path(Variable.get("urbancart_reports_dir", default="/opt/airflow/reports"))
        reports.mkdir(parents=True, exist_ok=True)
        (reports / f"{day.isoformat()}.json").write_text(json.dumps(data, indent=2), encoding="utf-8")

    loaded = load_sales()
    [wait_for_sales, create_tables()] >> loaded
    loaded >> check_quality() >> build_daily_summary() >> write_report()
