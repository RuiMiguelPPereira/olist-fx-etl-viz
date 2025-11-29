FROM apache/airflow:3.0.6

# Install system dependencies needed by sklearn, numpy, lightgbm, etc.
USER root
RUN apt-get update &&     apt-get install -y --no-install-recommends libgomp1 &&     rm -rf /var/lib/apt/lists/*

ENV AIRFLOW_HOME=/opt/airflow
ENV PYTHONPATH "${PYTHONPATH}:${AIRFLOW_HOME}"
COPY sql/ /opt/airflow/sql/

USER airflow
