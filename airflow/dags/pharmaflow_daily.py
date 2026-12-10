"""PharmaFlow daily DAG — M3: wiring only, logic lives in the package.

Task logic is in ``pharmaflow/orchestration.py`` as importable callables
(``ingest_task``, ``transform_task``, ``report_task``). This DAG wires
those exact callables with Airflow retries/backfill semantics; the same
callables are executed without a server by
``python -m pharmaflow run-daily --db <file> --data-dir sample_data``.

M25: each operator now wires the *recorded* wrapper from
``pharmaflow.task_run`` instead of the bare callable. The wrapper runs
the same task callable with the same retries, and records the outcome
into the shared task-path run row for the dag run's logical date (one
row per logical date, created by the first task, completed as tasks
finish; a retried task's latest outcome replaces its earlier one).
That is what makes Airflow-executed runs visible in the same
``pipeline_runs`` history the API and CLI serve (``GET
/pipeline-runs``, ``pharmaflow pipeline-runs`` — task-path rows carry
``"source": "task-path"``). The local equivalent is
``python -m pharmaflow run-task-path --db <file> --data-dir sample_data``,
which drives the same three wrappers in DAG order.

No Airflow server exists in the local portfolio environment, so the DAG
itself is *not* claimed as executed — the callables it wires are, via the
local runner and its tests (see STATUS.md).
"""
try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # allows import/checkout without Airflow installed
    DAG = None

from datetime import datetime, timedelta
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pharmaflow.task_run import (
    recorded_ingest_task,
    recorded_report_task,
    recorded_transform_task,
)

DB_PATH = "pharmaflow.db"
DATA_DIR = "sample_data"

if DAG is not None:
    with DAG("pharmaflow_daily", start_date=datetime(2026, 10, 22), schedule="@daily", catchup=False,
             default_args={"retries": 2, "retry_delay": timedelta(minutes=5), "owner": "franklin"}) as dag:
        t_ingest = PythonOperator(
            task_id="ingest", python_callable=recorded_ingest_task,
            op_kwargs={"db_path": DB_PATH, "data_dir": DATA_DIR})
        t_transform = PythonOperator(
            task_id="transform", python_callable=recorded_transform_task,
            op_kwargs={"db_path": DB_PATH})
        t_report = PythonOperator(
            task_id="report", python_callable=recorded_report_task,
            op_kwargs={"db_path": DB_PATH})
        t_ingest >> t_transform >> t_report
