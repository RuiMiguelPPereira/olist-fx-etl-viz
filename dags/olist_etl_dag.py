from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.python import PythonOperator
from src.olist_etl_to_db import load_csvs_to_postgres

from datetime import datetime, timedelta

with DAG(
    dag_id="olist_etl_dag",
    start_date=datetime.now() - timedelta(days=1),
    schedule=None,
    catchup=False,
    template_searchpath="/opt/airflow/sql"
) as dag:

    create_viz_tables = SQLExecuteQueryOperator(
        task_id="olist_01_create_tables",
        conn_id="tekne-db",
        sql="create_table_olist_etl.sql"
    )

    load_csvs = PythonOperator(
        task_id="olist_02_load_csvs_to_postgres",
        python_callable=load_csvs_to_postgres
    )

    create_viz_tables >> load_csvs