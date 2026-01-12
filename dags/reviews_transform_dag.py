from __future__ import annotations

from datetime import timedelta

import pandas as pd
from airflow.decorators import dag, task, task_group
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago

from shared.constants import (
    INPUT_FILENAME,
    INPUT_FILEPATH,
    OUTPUT_DIR,
    PROCESSED_DATASET,
    PROCESSED_FILEPATH,
    REPLACED_FILEPATH,
    SORTED_FILEPATH,
    TMP_DIR,
)
from shared.utils import clean_content_text, ensure_dirs, replace_nulls_with_dash


@dag(
    dag_id="reviews_transform_dag",
    start_date=days_ago(1),
    schedule="@once",  # The FileSensor makes this run event-like.
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["pandas", "datasets", "mongodb"],
)
def reviews_transform_dag():
    """DAG 1: wait for the raw CSV file, branch on empty/non-empty, then transform.

    Expected raw file location (inside the Airflow container):
        /opt/airflow/data/input/tiktok_google_play_reviews.csv

    The last transformation task emits an Airflow Dataset, which triggers DAG 2.
    """

    wait_for_input_file = FileSensor(
        task_id="wait_for_input_file",
        fs_conn_id="fs_default",
        filepath=INPUT_FILENAME,  # resolved relative to the fs_default base path
        poke_interval=30,
        timeout=60 * 60,  # 1 hour
        mode="poke",
    )

    @task.branch(task_id="branch_check_file_empty")
    def branch_check_file_empty() -> str:
        """Return the downstream task_id to follow based on whether the file is empty."""
        # Sensor guarantees the file exists, but we keep this defensive check.
        if not INPUT_FILEPATH.exists():
            return "log_empty_file"

        # Case 1: truly empty file (0 bytes)
        if INPUT_FILEPATH.stat().st_size == 0:
            return "log_empty_file"

        # Case 2: file has headers but no rows (or invalid CSV)
        try:
            head = pd.read_csv(INPUT_FILEPATH, nrows=1)
            if head.empty:
                return "log_empty_file"
        except pd.errors.EmptyDataError:
            return "log_empty_file"

        return "transformations.replace_nulls"

    log_empty_file = BashOperator(
        task_id="log_empty_file",
        bash_command="/opt/airflow/scripts/log_empty_file.sh '{{ params.filepath }}'",
        params={"filepath": str(INPUT_FILEPATH)},
    )

    @task_group(group_id="transformations")
    def transformations():
        """All transformation tasks live in a TaskGroup."""

        @task(task_id="replace_nulls")
        def replace_nulls() -> str:
            # Create output folders if needed
            ensure_dirs(OUTPUT_DIR, TMP_DIR)

            df = pd.read_csv(INPUT_FILEPATH, low_memory=False)
            df = replace_nulls_with_dash(df)
            df.to_csv(REPLACED_FILEPATH, index=False)
            return str(REPLACED_FILEPATH)

        @task(task_id="sort_by_created_date")
        def sort_by_created_date(source_path: str) -> str:
            ensure_dirs(OUTPUT_DIR, TMP_DIR)
            df = pd.read_csv(source_path, low_memory=False)

            # Source column in the provided dataset is called 'at'.
            # We create a normalized datetime column named 'created_date'.
            if "at" not in df.columns:
                raise ValueError("Expected column 'at' not found in input CSV")

            df["created_date"] = pd.to_datetime(df["at"], errors="coerce", utc=True)
            df = df.sort_values(by="created_date", na_position="last")

            df.to_csv(SORTED_FILEPATH, index=False)
            return str(SORTED_FILEPATH)

        @task(task_id="clean_content", outlets=[PROCESSED_DATASET])
        def clean_content(source_path: str) -> str:
            ensure_dirs(OUTPUT_DIR, TMP_DIR)
            df = pd.read_csv(source_path, low_memory=False)

            if "content" in df.columns:
                df["content"] = df["content"].apply(clean_content_text)

            df.to_csv(PROCESSED_FILEPATH, index=False)
            return str(PROCESSED_FILEPATH)

        # Dependency chain inside the group
        replaced_path = replace_nulls()
        sorted_path = sort_by_created_date(replaced_path)
        clean_content(sorted_path)

    branch = branch_check_file_empty()

    wait_for_input_file >> branch
    branch >> log_empty_file
    branch >> transformations()


reviews_transform_dag()
