from datetime import timedelta

import pendulum
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, task


def business_day():
    from airflow.sdk import get_current_context
    from zoneinfo import ZoneInfo

    logical_date = get_current_context()["logical_date"]
    return logical_date.astimezone(ZoneInfo("Asia/Tashkent")).date() - timedelta(days=1)


def setting(key, default):
    from airflow.sdk import Variable

    return Variable.get(key, default=default)


def connection():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id="urbancart_dw").get_conn()


def sales_available():
    from urbancart.files import sales_ready

    return sales_ready(
        setting("urbancart_landing_dir", "/opt/airflow/data/landing"),
        business_day(),
        float(setting("urbancart_min_store_share", 0.8)),
    )


with DAG(
    dag_id="urbancart_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 2, tz="Asia/Tashkent"),
    end_date=pendulum.datetime(2026, 12, 15, 6, tz="Asia/Tashkent"),
    catchup=True,
    max_active_runs=1,
    default_args={"owner": "data-team", "retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["urbancart"],
) as dag:
    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=sales_available,
        mode="reschedule",
        poke_interval=600,
        timeout=10800,
    )

    @task
    def create_tables():
        from contextlib import closing
        from urbancart.warehouse import create_tables as create

        with closing(connection()) as conn:
            create(conn)

    @task
    def load_sales():
        from contextlib import closing
        from urbancart import files, transform, warehouse

        day = business_day()
        landing = setting("urbancart_landing_dir", "/opt/airflow/data/landing")
        expected = set(files.expected_stores(landing, day))
        paths = files.list_sales_files(landing, day)
        catalog = transform.load_catalog(landing)
        batches = {
            store: transform.read_sales_file(path, day, catalog)
            for store, path in paths.items() if store in expected
        }
        with closing(connection()) as conn:
            warehouse.load_sales(conn, day, batches)
        return {"business_date": day.isoformat(), "stores": len(batches),
                "rows_loaded": sum(len(batch.rows) for batch in batches.values())}

    @task
    def check_quality():
        from contextlib import closing
        from airflow.exceptions import AirflowFailException
        from urbancart.warehouse import check_quality as check

        with closing(connection()) as conn:
            problems = check(conn, business_day(), float(setting("urbancart_max_reject_rate", 0.05)))
        if problems:
            raise AirflowFailException(", ".join(problems))

    @task
    def build_daily_summary():
        from contextlib import closing
        from urbancart.warehouse import build_daily_summary as build

        with closing(connection()) as conn:
            build(conn, business_day())

    @task
    def write_report():
        import json
        from contextlib import closing
        from pathlib import Path
        from urbancart import files, report

        day = business_day()
        landing = setting("urbancart_landing_dir", "/opt/airflow/data/landing")
        expected = files.expected_stores(landing, day)
        paths = files.list_sales_files(landing, day)
        with closing(connection()) as conn:
            result = report.build_report(conn, day, expected, paths)
        folder = Path(setting("urbancart_reports_dir", "/opt/airflow/reports"))
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"{day.isoformat()}.json").write_text(json.dumps(result, indent=2), encoding="utf-8")

    created = create_tables()
    loaded = load_sales()
    checked = check_quality()
    summarized = build_daily_summary()
    written = write_report()
    [wait_for_sales, created] >> loaded >> checked >> summarized >> written
