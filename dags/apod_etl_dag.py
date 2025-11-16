from __future__ import annotations

import logging
import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any, Dict

import requests
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowFailException
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago
from dotenv import load_dotenv

LOGGER = logging.getLogger(__name__)
NASA_APOD_URL = "https://api.nasa.gov/planetary/apod"
REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.append(str(REPO_ROOT))
ENV_PATH = REPO_ROOT / ".env"
if ENV_PATH.exists():
    load_dotenv(ENV_PATH)

from include.apod_processing import record_to_dataframe, transform_apod_payload

TARGET_DATA_PATH = Path(os.getenv("TARGET_DATA_PATH", REPO_ROOT / "data" / "apod_data.csv")).resolve()
APOD_TABLE_NAME = os.getenv("APOD_TABLE_NAME", "apod_daily")
APOD_DB_CONN_ID = os.getenv("APOD_DB_CONN_ID", "postgres_apod")
GIT_MAIN_BRANCH = os.getenv("GIT_MAIN_BRANCH", "main")


def _validate_table_name(table_name: str) -> str:
    allowed = {"_"}
    if not table_name or any(ch not in allowed and not ch.isalnum() for ch in table_name):
        raise AirflowFailException(f"Invalid Postgres table name: {table_name}")
    return table_name


def _get_api_key() -> str:
    return os.getenv("NASA_APOD_API_KEY") or Variable.get("nasa_apod_api_key", default_var="DEMO_KEY")


def _run_command(command: list[str], capture_output: bool = True) -> str:
    LOGGER.info("Running command: %s", " ".join(command))
    completed = subprocess.run(
        command,
        cwd=REPO_ROOT,
        text=True,
        capture_output=capture_output,
        check=True,
    )
    return completed.stdout.strip() if capture_output else ""


def _current_git_branch() -> str:
    try:
        return _run_command(["git", "rev-parse", "--abbrev-ref", "HEAD"])
    except subprocess.CalledProcessError as exc:  # type: ignore[attr-defined]
        LOGGER.warning("Unable to detect Git branch: %s", exc)
        return ""


validated_table = _validate_table_name(APOD_TABLE_NAME)


default_args = {
    "owner": "mlops",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="apod_daily_etl",
    default_args=default_args,
    schedule_interval="0 5 * * *",
    start_date=days_ago(1),
    catchup=False,
    tags=["apod", "mlops", "dvc"],
) as dag:

    @task(task_id="extract_data", retries=3, retry_delay=timedelta(minutes=1))
    def extract_data(**context) -> Dict[str, Any]:
        target_date = context["logical_date"].date().isoformat()
        params = {"api_key": _get_api_key(), "date": target_date}
        response = requests.get(NASA_APOD_URL, params=params, timeout=30)
        response.raise_for_status()
        payload = response.json()
        LOGGER.info("Fetched APOD for %s", target_date)
        return payload

    @task(task_id="transform_data")
    def transform_data(payload: Dict[str, Any]) -> Dict[str, Any]:
        record = transform_apod_payload(payload)
        LOGGER.info("Transformed payload for %s", record["apod_date"])
        return record

    @task(task_id="load_postgres")
    def load_postgres(record: Dict[str, Any]) -> str:
        hook = PostgresHook(postgres_conn_id=APOD_DB_CONN_ID)
        sql = f"""
        INSERT INTO {validated_table} (apod_date, title, media_type, url, hdurl, explanation, service_version, updated_at)
        VALUES (%(apod_date)s, %(title)s, %(media_type)s, %(url)s, %(hdurl)s, %(explanation)s, %(service_version)s, CURRENT_TIMESTAMP)
        ON CONFLICT (apod_date) DO UPDATE SET
            title = EXCLUDED.title,
            media_type = EXCLUDED.media_type,
            url = EXCLUDED.url,
            hdurl = EXCLUDED.hdurl,
            explanation = EXCLUDED.explanation,
            service_version = EXCLUDED.service_version,
            updated_at = CURRENT_TIMESTAMP;
        """
        hook.run(sql, parameters=record)
        return f"Loaded {record['apod_date']} into Postgres"

    @task(task_id="persist_csv")
    def persist_csv(record: Dict[str, Any]) -> str:
        TARGET_DATA_PATH.parent.mkdir(parents=True, exist_ok=True)
        dataframe = record_to_dataframe(record)
        dataframe.to_csv(TARGET_DATA_PATH, index=False)
        LOGGER.info("Wrote CSV to %s", TARGET_DATA_PATH)
        return str(TARGET_DATA_PATH)

    @task(task_id="version_with_dvc")
    def version_with_dvc(csv_path: str) -> Dict[str, str]:
        csv_relative = os.path.relpath(csv_path, REPO_ROOT)
        _run_command([sys.executable, "-m", "dvc", "add", csv_relative, "--force"])
        dvc_file = (REPO_ROOT / f"{csv_relative}.dvc").resolve()
        artifacts: Dict[str, str] = {"dvc_path": str(dvc_file)}
        dataset_gitignore = (Path(csv_path).resolve().parent / ".gitignore")
        if dataset_gitignore.exists():
            artifacts["data_gitignore"] = str(dataset_gitignore.resolve())
        return artifacts

    @task(task_id="git_commit_metadata")
    def git_commit_metadata(dvc_artifacts: Dict[str, str], **context) -> str:
        dvc_absolute = Path(dvc_artifacts["dvc_path"]).resolve()
        relative_dvc = os.path.relpath(dvc_absolute, REPO_ROOT)
        files_to_track = [relative_dvc]
        data_gitignore = dvc_artifacts.get("data_gitignore")
        if data_gitignore:
            files_to_track.append(os.path.relpath(Path(data_gitignore).resolve(), REPO_ROOT))
        status = _run_command(["git", "status", "--porcelain", *files_to_track])
        if not status:
            LOGGER.info("No DVC metadata changes detected; skipping commit")
            return "No changes"
        _run_command(["git", "add", *files_to_track])
        branch = _current_git_branch()
        if GIT_MAIN_BRANCH and branch and branch != GIT_MAIN_BRANCH:
            LOGGER.warning(
                "Committing DVC metadata on branch %s (expected %s)",
                branch,
                GIT_MAIN_BRANCH,
            )
        commit_message = f"Track APOD data for {context['ds']}"
        _run_command(["git", "commit", "-m", commit_message])
        return commit_message

    raw = extract_data()
    normalized = transform_data(raw)
    db_task = load_postgres(normalized)
    csv_task = persist_csv(normalized)
    dvc_task = version_with_dvc(csv_task)
    git_task = git_commit_metadata(dvc_task)

    [db_task, csv_task] >> dvc_task >> git_task
