"""
Daily demand pipeline for the restaurant chain.

    replay_upstream  ->  ingest (POS JSON files, weather API, holiday API)  ->  dbt staging -> marts (features)
                       ->  train + forecast  ->  dbt forecast models -> observability  ->  health check

`replay_upstream` stands in for the POS: it releases the next day's order export. In a real deployment it
is removed and the ingest tasks pick up whatever the POS dropped.
"""

import logging
import os
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task, task_group
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PROJECT = Path(os.getenv("PROJECT_DIR", "/opt/project"))
UPSTREAM = Path(os.getenv("UPSTREAM_DIR", PROJECT / "data" / "upstream"))
LANDING = Path(os.getenv("LANDING_DIR", PROJECT / "data" / "landing"))
# cautious: a test only runs in a step when every model it reads was built in that step
DBT_FLAGS = f"--indirect-selection cautious --project-dir {PROJECT}/dbt --profiles-dir {PROJECT}/dbt"

log = logging.getLogger(__name__)


def notify_failure(context):
    # hook for Slack/Teams/email; kept as a log line so the project runs without credentials
    ti = context["task_instance"]
    log.error("pipeline failure: dag=%s task=%s run=%s", ti.dag_id, ti.task_id, context["run_id"])


default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=int(os.getenv("RETRY_DELAY_MINUTES", "2"))),
    "on_failure_callback": notify_failure,
}


@dag(
    dag_id="fnb_daily",
    description="Ingest a day of POS orders, rebuild features and forecast the next 7 days",
    schedule="0 3 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["fnb", "forecasting"],
)
def fnb_daily():

    @task
    def replay_upstream() -> str:
        from pipeline import replay_upstream as upstream

        day = upstream.next_day(LANDING)
        if day is None:
            raise AirflowFailException("landing is empty, trigger fnb_bootstrap first")
        if day > upstream.upstream_dates(UPSTREAM)[1]:
            raise AirflowSkipException(f"no upstream data after {day - timedelta(days=1)}")
        upstream.release_files(UPSTREAM, LANDING, day)
        return day.isoformat()

    @task_group
    def ingest(business_date: str):

        @task
        def load_pos(**context):
            from ingestion.load_files import load_all

            totals, failures = load_all(LANDING, context["run_id"], sources=["pos_orders"])
            log.info("pos_orders: %s", totals.get("pos_orders"))
            if failures:
                raise RuntimeError(f"{failures} POS file(s) failed")

        @task
        def load_reference_apis(day: str, **context):
            from ingestion import apis
            from ingestion.load_files import load_all
            from pipeline import replay_upstream as upstream

            first = upstream.upstream_dates(UPSTREAM)[0]
            last = date.fromisoformat(day) + timedelta(days=7)
            log.info("weather: %s", apis.download_weather(LANDING, first, last))
            log.info("holidays: %s", apis.download_holidays(LANDING, first, last))
            totals, failures = load_all(LANDING, context["run_id"], sources=["weather", "holidays"])
            log.info("apis: %s", totals)
            if failures:
                raise RuntimeError(f"{failures} reference file(s) failed")

        load_pos()
        load_reference_apis(business_date)

    env = {"PIPELINE_RUN_ID": "{{ run_id }}", **{k: v for k, v in os.environ.items()
                                                  if k.startswith(("WAREHOUSE_", "DBT_"))}}

    # staging is tested on its own first so bad source data stops the run before the heavy models
    dbt_staging = BashOperator(
        task_id="dbt_build_staging",
        bash_command=f"dbt build --select path:models/staging {DBT_FLAGS}",
        env=env, append_env=True,
    )
    dbt_marts = BashOperator(
        task_id="dbt_build_marts",
        bash_command=f"dbt build --select path:models/intermediate path:models/marts path:tests {DBT_FLAGS}",
        env=env, append_env=True,
    )
    forecast = BashOperator(
        task_id="train_and_forecast",
        bash_command=f"cd {PROJECT} && python -m forecasting.train",
        env=env, append_env=True,
    )
    dbt_forecast = BashOperator(
        task_id="dbt_build_forecast",
        bash_command=f"dbt build --select path:models/forecast {DBT_FLAGS}",
        env=env, append_env=True,
    )
    dbt_observability = BashOperator(
        task_id="dbt_build_observability",
        bash_command=f"dbt build --select path:models/observability {DBT_FLAGS}",
        env=env, append_env=True,
        trigger_rule="all_done",
    )

    @task(trigger_rule="all_done")
    def health_check():
        from ingestion.common import warehouse_connection

        conn = warehouse_connection()
        with conn.cursor() as cur:
            cur.execute("select check_name, status, detail from observability.obs_pipeline_health order by 1")
            checks = cur.fetchall()
        conn.close()
        for name, status, detail in checks:
            log.info("%-35s %-5s %s", name, status, detail)
        errors = [c for c in checks if c[1] == "error"]
        if errors:
            raise AirflowFailException(f"{len(errors)} health check(s) in error: {[c[0] for c in errors]}")

    day = replay_upstream()
    ingest(day) >> dbt_staging >> dbt_marts >> forecast >> dbt_forecast >> dbt_observability >> health_check()


@dag(
    dag_id="fnb_bootstrap",
    description="Unpack the POS history and load it up to a date, then train and forecast (run once)",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"owner": "data-platform"},
    params={"through": Param("2026-06-20", type="string", description="last business date to load")},
    tags=["fnb", "setup"],
)
def fnb_bootstrap():
    BashOperator(
        task_id="bootstrap_through_date",
        bash_command=f"cd {PROJECT} && python -m pipeline bootstrap --through {{{{ params.through }}}}",
        env={"RUN_ID": "{{ run_id }}"}, append_env=True,
    )


fnb_daily()
fnb_bootstrap()
