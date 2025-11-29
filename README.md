# ETL & Visualization Pipeline  
**Author: Rui Miguel Pereira**

Lightweight demo project that ingests FX rates and the Olist e‑commerce datasets, performs Python transformations, stores results in Postgres, and showcases Airflow orchestration, Docker deployment, SQL schema, and Power BI reporting.

Goals
- Demonstrate an end-to-end data pipeline using Apache Airflow and Docker.
- Transform and load FX rates and Olist datasets with Python & SQL.
- Provide artifacts for visualization in Power BI and exploratory analysis notebooks.

Quick links
- DAGs: [dags/fx_rates_dag.py](dags/fx_rates_dag.py), [dags/olist_etl_dag.py](dags/olist_etl_dag.py), [dags/olist_ml_dag.py](dags/olist_ml_dag.py)  
- ETL code: [src/fx_rates_to_db.py](src/fx_rates_to_db.py), [src/olist_etl_to_db.py](src/olist_etl_to_db.py), [src/olist_ml_to_db.py](src/olist_ml_to_db.py)  
- SQL schemas: [sql/create_table_fx_rates.sql](sql/create_table_fx_rates.sql), [sql/create_table_olist_etl.sql](sql/create_table_olist_etl.sql), [sql/create_table_olist_ml.sql](sql/create_table_olist_ml.sql)  
- Compose / Docker: [docker-compose.yaml](docker-compose.yaml), [Dockerfile](Dockerfile), [.env](.env)  
- Local data samples: [data/olist_customers_dataset.csv](data/olist_customers_dataset.csv) and other CSVs in [data/](data/)  
- Notebooks & reports: [notebooks/eda.ipynb](notebooks/eda.ipynb), [notebooks/machine-learning.ipynb](notebooks/machine-learning.ipynb), HTML reports in [notebooks/html_reports/](notebooks/html_reports/)  
- Power BI assets: [powerbi/](powerbi/)

What this repo contains
- Orchestration: Airflow DAGs in [dags/](dags/) — see DAG ids and logic in each file:
  - [`fx_rates_etl_dag`](dags/fx_rates_dag.py)
  - [`olist_etl_dag`](dags/olist_etl_dag.py)
  - [`olist_ml_dag`](dags/olist_ml_dag.py)
- Transformation scripts in [src/](src/) that the DAGs call:
  - [src/fx_rates_to_db.py](src/fx_rates_to_db.py)
  - [src/olist_etl_to_db.py](src/olist_etl_to_db.py)
  - [src/olist_ml_to_db.py](src/olist_ml_to_db.py)
- SQL DDL to create schemas/tables in [sql/](sql/):
  - [sql/create_table_fx_rates.sql](sql/create_table_fx_rates.sql)
  - [sql/create_table_olist_etl.sql](sql/create_table_olist_etl.sql)
  - [sql/create_table_olist_ml.sql](sql/create_table_olist_ml.sql)
- Dockerized Airflow + Postgres orchestration via [docker-compose.yaml](docker-compose.yaml).

Quickstart (development)
1. Copy and edit [.env](.env) 
2. Start services:
   - docker-compose up -d
   - Monitor logs with docker-compose logs -f
3. Airflow UI:
   - Open the web UI (configured port in docker-compose) and unpause DAGs: see [dags/](dags/).
4. Run DAGs manually or let the scheduler run them.

Enjoy — this repo is organized to make demoing Airflow + Docker + SQL + Power BI straightforward