from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
from src.olist_ml_to_db import load_ml_to_postgres

with DAG(
    dag_id="olist_ml_dag",
    start_date=datetime.now() - timedelta(days=1),
    schedule=None,
    catchup=False,
    template_searchpath="/opt/airflow/sql"
) as dag:

    create_viz_tables = SQLExecuteQueryOperator(
        task_id="olist_01_create_ml_tables",
        conn_id="tekne-db",
        sql="create_table_olist_ml.sql"
    )

    load_ml = PythonOperator(
        task_id="olist_02_load_ml_to_postgres",
        python_callable=load_ml_to_postgres
    )

    create_viz_tables >> load_ml