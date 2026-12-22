"""Check weekly for a new FDA quarter and rebuild everything when there is one.

The FDA publishes about a month after each quarter ends, on no fixed day, so the DAG looks every Monday
and stops early when nothing has changed. Every step is idempotent and can be re-run on its own.
"""
import json
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sdk import DAG

HOME = os.environ.get("SAFETY_HOME", "/opt/safety")
DATA = Path(os.environ.get("SAFETY_DATA_DIR", f"{HOME}/data"))
PYTHON = os.environ.get("SAFETY_PYTHON", "/opt/venvs/safety/bin/python")
DBT = os.environ.get("SAFETY_DBT", "/opt/venvs/dbt/bin/dbt")
MARKER = DATA / "last_success.json"


def current_files() -> dict:
    manifest = json.loads((DATA / "landing" / "manifest.json").read_text())
    return {quarter: entry["sha256"] for quarter, entry in manifest.items()}


def has_new_data() -> bool:
    """Compare with the last run that finished, not the last download, so a failed run is retried."""
    return not MARKER.exists() or json.loads(MARKER.read_text()) != current_files()


def mark_success() -> None:
    MARKER.write_text(json.dumps(current_files()))


with DAG(
    dag_id="drug_safety_quarterly",
    description="FDA adverse event reports to safety signals",
    schedule="0 5 * * 1",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10), "execution_timeout": timedelta(hours=3)},
    tags=["health"],
    doc_md=__doc__,
) as dag:

    def step(task_id: str, command: str, folder: str = "", **kw) -> BashOperator:
        return BashOperator(task_id=task_id, bash_command=command, cwd=os.path.join(HOME, folder),
                            append_env=True, env={"PYTHONPATH": f"{HOME}/src"}, **kw)

    ingest = step("ingest", f"{PYTHON} -m safety ingest --refresh-latest")
    gate = ShortCircuitOperator(task_id="is_there_new_data", python_callable=has_new_data)
    clean = step("clean", f"{PYTHON} -m safety clean")
    names = step("resolve_drug_names", f"{PYTHON} -m safety names")
    cases = step("count_cases", f"{PYTHON} -m safety cases")
    publish = step("publish", f"{PYTHON} -m safety publish")
    dbt = step("dbt_build", f"{DBT} build --profiles-dir .", "dbt", retries=0)
    report = step("report", f"{PYTHON} -m safety report")
    done = PythonOperator(task_id="mark_success", python_callable=mark_success)

    ingest >> gate >> clean >> names >> cases >> publish >> dbt >> report >> done
