# Custom Airflow image with extra libraries required by the DAGs
FROM apache/airflow:2.8.4-python3.11

USER root

# Minimal OS deps for healthcheck, etc.
RUN apt-get update \
  && apt-get install -y --no-install-recommends curl \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
