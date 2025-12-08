# ETL, Machine Learning & AI Pipeline

**Author: Rui Miguel Pereira**

This repository is a lightweight but complete demonstration of an
end‑to‑end data, machine‑learning, and AI pipeline.\
It ingests FX rates and Olist e‑commerce datasets, performs
transformations in Python, stores results in Postgres, orchestrates
workflows with Airflow, and provides Power BI dashboards and exploratory
notebooks.

In addition, the project includes **machine learning forecasting
models** (Linear Regression, **ARIMA**, and **LightGBM Regressor**) and
an **AI‑powered product classification module** using a **Large Language
Model (LLM) from Hugging Face**.

------------------------------------------------------------------------

## Goals

-   Demonstrate an end‑to‑end ETL + ML + AI pipeline using **Apache
    Airflow**, **Docker**, and **Postgres**.
-   Transform and load FX rates and Olist datasets using **Python &
    SQL**.
-   Train forecasting models using Linear Regression, ARIMA, and
    LightGBM Regressor.
-   Classify product category text using a Hugging Face LLM.
-   Provide visualization artifacts for **Power BI** and exploratory
    **Jupyter notebooks**.

------------------------------------------------------------------------

## Quick Links

-   **DAGs**:\
    [dags/fx_rates_dag.py](dags/fx_rates_dag.py) ·\
    [dags/olist_etl_dag.py](dags/olist_etl_dag.py) ·\
    [dags/olist_ml_dag.py](dags/olist_ml_dag.py) ·\
    [dags/olist_ai_dag.py](dags/olist_ai_dag.py)

-   **ETL / ML / AI Scripts**:\
    [src/fx_rates_to_db.py](src/fx_rates_to_db.py)\
    [src/olist_etl_to_db.py](src/olist_etl_to_db.py)\
    [src/olist_ml_to_db.py](src/olist_ml_to_db.py)\
    [src/olist_ai_to_db.py](src/olist_ai_to_db.py)

-   **SQL Schemas**:\
    [sql/create_table_fx_rates.sql](sql/create_table_fx_rates.sql)\
    [sql/create_table_olist_etl.sql](sql/create_table_olist_etl.sql)\
    [sql/create_table_olist_ml.sql](sql/create_table_olist_ml.sql)\
    [sql/create_table_olist_ai.sql](sql/create_table_olist_ai.sql)

-   **Dockerized Infrastructure**:\
    [docker-compose.yaml](docker-compose.yaml)\
    [Dockerfile](Dockerfile)\
    [.env](.env)

-   **Data Samples**:\
    CSVs in [data/](data/)

-   **Notebooks & Reports**:\
    [notebooks/olist-eda.ipynb](notebooks/olist-eda.ipynb)\
    [notebooks/olist-machine-learning.ipynb](notebooks/olist-machine-learning.ipynb)\
    [notebooks/olist-artificial-intelligence.ipynb](notebooks/olist-artificial-intelligence.ipynb)\
    HTML reports in [notebooks/html_reports/](notebooks/html_reports/)

-   **Power BI**:\
    [powerbi/](powerbi/)

------------------------------------------------------------------------

## What This Repository Contains

### Orchestration (Airflow DAGs)

-   `fx_rates_etl_dag` --- FX ingestion & transformations\
-   `olist_etl_dag` --- Olist ETL pipeline\
-   `olist_ml_dag` --- ML forecasting using Linear Regression, ARIMA &
    LightGBM\
-   `olist_ai_dag` --- AI‑based product classification with Hugging Face
    LLMs

### Transformations & Model Code (src/)

Scripts executed by Airflow: - FX ETL → `fx_rates_to_db.py` - Olist ETL
→ `olist_etl_to_db.py` - ML Forecasting → `olist_ml_to_db.py`\
- Linear Regression\
- ARIMA time‑series model\
- LightGBM Regressor\
- AI Product Classification → `olist_ai_to_db.py`\
- Uses a Hugging Face LLM to infer category names from product text

### SQL DDL

Located in `/sql`, defining tables and schemas needed for ETL, ML
outputs, and AI classification.

### Dockerized Orchestration

`docker-compose.yaml` spins up: - Airflow (scheduler, webserver,
workers) - Postgres - Supporting infrastructure

------------------------------------------------------------------------

## Quickstart (Development)

1.  Configure the environment file:\
    Copy `.env` → edit connection parameters.

2.  Start services:

    ``` bash
    docker-compose up -d
    docker-compose logs -f
    ```

3.  Access Airflow UI: Open the configured port (see docker-compose) and
    **unpause the DAGs**.

4.  Trigger DAGs manually or allow the scheduler to manage them.

------------------------------------------------------------------------

## Summary

This repository aims to make demonstrating **Airflow + Docker + SQL +
ML + LLM AI + Power BI** simple, structured, and production‑inspired.\
Enjoy exploring, extending, and experimenting with the full pipeline!
