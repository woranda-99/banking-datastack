# Dockerfile-airflow
FROM apache/airflow:2.9.3

# Switch to airflow user first
USER airflow

# Install dbt packages
RUN pip install --no-cache-dir dbt-core dbt-snowflake

USER root
RUN apt-get update && apt-get install -y git && rm -rf /var/lib/apt/lists/*
USER airflow
