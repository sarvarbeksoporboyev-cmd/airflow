from __future__ import annotations

from pathlib import Path

from airflow.datasets import Dataset

# Mounted from ./data (repo) into /opt/airflow/data (container)
DATA_DIR = Path("/opt/airflow/data")
INPUT_DIR = DATA_DIR / "input"
OUTPUT_DIR = DATA_DIR / "output"
TMP_DIR = OUTPUT_DIR / "tmp"

# The filename your FileSensor will watch for.
INPUT_FILENAME = "tiktok_google_play_reviews.csv"
INPUT_FILEPATH = INPUT_DIR / INPUT_FILENAME

# Intermediate outputs
REPLACED_FILEPATH = TMP_DIR / "01_nulls_replaced.csv"
SORTED_FILEPATH = TMP_DIR / "02_sorted.csv"

# Final output
PROCESSED_FILEPATH = OUTPUT_DIR / "processed_reviews.csv"

# Dataset (Asset) used for data-aware scheduling
PROCESSED_DATASET = Dataset(f"file://{PROCESSED_FILEPATH}")
