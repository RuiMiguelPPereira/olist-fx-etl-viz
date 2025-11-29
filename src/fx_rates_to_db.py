import requests
import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine, text
from airflow.sdk import Connection
from airflow.models import Variable

def fetch_fx_rates(base_currency='BRL'):

    api_key = Variable.get("FX_API_KEY")

    url = f'https://v6.exchangerate-api.com/v6/{api_key}/latest/{base_currency}'
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()

    conversion_rates = data.get("conversion_rates", {})
    extraction_date = datetime.now().strftime("%Y-%m-%d")

    records = [
        {
            "base_currency": base_currency,
            "other_currency": currency,
            "fx_rate": rate,
            "extraction_date": extraction_date
        }
        for currency, rate in conversion_rates.items()
    ]

    df = pd.DataFrame(records)
    table_name = 'dim_fx_rates'

    conn = Connection.get("tekne-db")

    if conn.get_uri().startswith('postgres://'):
        conn_uri = conn.get_uri().replace('postgres://', 'postgresql+psycopg2://')
    else:
        conn_uri = conn.get_uri()

    engine = create_engine(conn_uri)

    with engine.begin() as conn:
        full_table = f'viz."{table_name}"'
        conn.execute(text(f'TRUNCATE TABLE {full_table};'))

        df.to_sql(
            table_name,
            con=conn,
            schema="viz",
            if_exists="append",
            index=False,
            method="multi",
            chunksize=1000
        )
