from __future__ import annotations

from datetime import timedelta
from urllib.parse import quote_plus

import pandas as pd
from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from airflow.utils.dates import days_ago
from pymongo import MongoClient
from pymongo.errors import BulkWriteError

from shared.constants import PROCESSED_DATASET, PROCESSED_FILEPATH


def _build_mongo_uri(conn_id: str) -> tuple[str, str]:
    """Build a MongoDB URI and return (uri, db_name) from an Airflow connection."""
    conn = BaseHook.get_connection(conn_id)

    host = conn.host or "mongo"
    port = conn.port or 27017

    # In Airflow connections, the 'schema' field is typically used as the database name.
    db_name = conn.schema or conn.extra_dejson.get("database") or "airflow_reviews"

    if conn.login:
        user = quote_plus(conn.login)
        pwd = quote_plus(conn.password or "")
        auth = f"{user}:{pwd}@"
    else:
        auth = ""

    uri = f"mongodb://{auth}{host}:{port}"
    return uri, db_name


@dag(
    dag_id="reviews_load_to_mongo_dag",
    start_date=days_ago(1),
    schedule=[PROCESSED_DATASET],
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["mongodb", "datasets"],
)
def reviews_load_to_mongo_dag():
    """DAG 2: triggered by updates to the processed Dataset; loads CSV into MongoDB."""

    @task(task_id="load_processed_csv_to_mongodb")
    def load_processed_csv_to_mongodb(
        mongo_conn_id: str = "mongo_local",
        collection_name: str = "reviews",
        batch_size: int = 5000,
    ) -> int:
        uri, db_name = _build_mongo_uri(mongo_conn_id)

        client = MongoClient(uri)
        db = client[db_name]
        col = db[collection_name]

        # Make repeated runs idempotent-ish by preventing duplicate reviewId values.
        # (If you re-run the loader DAG, duplicates will be ignored via BulkWriteError handling.)
        col.create_index("reviewId", unique=True)

        inserted_total = 0

        # Stream the file in chunks to keep memory usage reasonable.
        for chunk in pd.read_csv(PROCESSED_FILEPATH, chunksize=batch_size, low_memory=False):
            # Parse the processed datetime column (created in DAG 1)
            if "created_date" in chunk.columns:
                chunk["created_date"] = pd.to_datetime(
                    chunk["created_date"], errors="coerce", utc=True
                ).dt.to_pydatetime()

            # Ensure score is numeric
            if "score" in chunk.columns:
                chunk["score"] = pd.to_numeric(chunk["score"], errors="coerce")

            # Convert pandas NaNs to None for Mongo
            chunk = chunk.where(pd.notnull(chunk), None)
            records = chunk.to_dict(orient="records")

            if not records:
                continue

            try:
                result = col.insert_many(records, ordered=False)
                inserted_total += len(result.inserted_ids)
            except BulkWriteError as e:
                # Ignore duplicate key errors (likely from re-running the DAG).
                # Keep counting the successful inserts that Mongo reports.
                inserted_total += e.details.get("nInserted", 0)

        client.close()
        return inserted_total

    load_processed_csv_to_mongodb()


reviews_load_to_mongo_dag()
