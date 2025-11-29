from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
from src.fx_rates_to_db import fetch_fx_rates

with DAG(
    dag_id="fx_rates_etl_dag",
    start_date=datetime.now() - timedelta(days=1),
    schedule=None,
    catchup=False,
    template_searchpath="/opt/airflow/sql"
) as dag:

    create_viz_table = SQLExecuteQueryOperator(
        task_id="fx_rates_01_create_tables",
        conn_id="tekne-db",
        sql="create_table_fx_rates.sql", 
    )

    load_csv = PythonOperator(
        task_id="fx_rates_02_load_csv_to_postgres",
        python_callable=fetch_fx_rates
    )

    create_viz_table >> load_csv