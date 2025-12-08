from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
from src.olist_ai_to_db import generate_ai_categories

with DAG(
    dag_id="olist_ai_dag",
    start_date=datetime.now() - timedelta(days=1),
    schedule=None,
    catchup=False,
    template_searchpath="/opt/airflow/sql"
) as dag:

    create_viz_tables = SQLExecuteQueryOperator(
        task_id="olist_01_create_ai_tables",
        conn_id="tekne-db",
        sql="create_table_olist_ai.sql"
    )

    load_ai = PythonOperator(
        task_id="olist_02_load_ai_to_postgres",
        python_callable=generate_ai_categories
    )

    create_viz_tables >> load_ai