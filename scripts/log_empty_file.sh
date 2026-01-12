#!/usr/bin/env bash
set -euo pipefail

FILE_PATH="${1:-/opt/airflow/data/input/tiktok_google_play_reviews.csv}"
TS=$(date -u '+%Y-%m-%dT%H:%M:%SZ')

echo "[$TS] Input file is empty: ${FILE_PATH}"
