"""One source month per DAG run. Use constrained, single-host execution."""

import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

ROOT = Path(os.environ["ATLAS_PROJECT"]).resolve()
with DAG(
    dag_id="atlas_monthly",
    start_date=pendulum.datetime(2024, 4, 1, tz="America/New_York"),
    schedule="0 6 15 * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    params={
        "month": Param(
            None, type=["null", "string"], pattern=r"^20[0-9]{2}-(0[1-9]|1[0-2])$"
        )
    },
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(hours=1),
    },
) as dag:
    previous = None
    for name, command in [
        ("ingest", "./atlas ingest"),
        ("audit", "make audit"),
        ("compact", "make lake"),
        ("iceberg", "make iceberg"),
        ("warehouse", "make warehouse"),
        ("forecast", "make forecast"),
        ("reconcile", "make replay"),
        ("report", "make report"),
    ]:
        task = BashOperator(
            task_id=name,
            bash_command=command,
            cwd=str(ROOT),
            append_env=True,
            env={
                "ATLAS_MONTH": "{{ params.month or data_interval_end.in_timezone('America/New_York').subtract(months=3).strftime('%Y-%m') }}"
            },
        )
        if previous is not None:
            previous >> task
        previous = task
