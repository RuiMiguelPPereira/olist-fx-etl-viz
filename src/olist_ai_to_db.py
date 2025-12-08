import pandas as pd
import requests 
import json
import time
import re
from airflow.models import Variable
from sqlalchemy import create_engine, text
from airflow.sdk import Connection
from airflow.models import Variable

def generate_ai_categories():

    # --- 1. Load products dataset ---
    data_path = "/opt/airflow/data/"
    products =  pd.read_csv(f"{data_path}/olist_products_dataset.csv")

    # --- 2. Clean product category names ---

    def clean_category_names(df: pd.DataFrame, col: str) -> pd.DataFrame:
        df[col] = (df[col]
            .str.replace('_', ' ')
            .str.lower()
            .str.replace(r'\d+', '', regex=True)
            .str.strip()
            )
        return df

    products = clean_category_names(products, 'product_category_name')

    lista = set(products['product_category_name'])
    lista_str = ", ".join(map(str, lista))

    # --- 3. Query LLM for category grouping ---

    def ask_llm(row_value, api_key):

        headers = {
            'Content-Type': 'application/json',
            'Authorization': f'Bearer {api_key}'
        }

        data = {
            'model': 'deepseek-ai/DeepSeek-V3.2:novita',
            'messages': [
                {
                    'role': 'user',
                    'content': f'''
                        Analyze the following product list {row_value} and create a less granular categorization by grouping similar items together in Portuguese.
                        Output: Return a JSON like: {{'livros': 'livros tecnicos'}}. Please answer only, but ONLY the json results,
                        don't say or add nothing more.
                        RETURN A VALID JSON, AND ONLY JSON, BUT A PROPER WELL FORMATTED JSON.
                    '''
                }
            ]
        }

        attempts = 0
        response = None
        while attempts < 2:
            try: 
                response = requests.post(
                    'https://router.huggingface.co/v1/chat/completions', 
                    headers=headers, 
                    data=json.dumps(data), 
                    proxies={'http': None, 'https': None}
                )
                time.sleep(2)
                if response.status_code == 200:
                    response = response.json()
                    response = response.get('choices')[0].get('message').get('content')
                    response = response['value']
                    break
                else:
                    attempts += 1
                    continue

            except (ValueError, Exception) as e:
                attempts += 1

        return response

    api_key = Variable.get("HUGGINGFACE_API_KEY")
    response = ask_llm(row_value=lista_str, api_key=api_key)

    # --- 4. Clean and parse LLM response ---

    def clean_json(raw_text):

        cleaned = re.sub(r"```json|```", "", raw_text, flags=re.IGNORECASE).strip()

        # Remove leading/trailing quotes if they exist
        if cleaned.startswith("'") and cleaned.endswith("'"):
            cleaned = cleaned[1:-1]
        if cleaned.startswith('"') and cleaned.endswith('"'):
            cleaned = cleaned[1:-1]

        # Decode escaped newlines (\n) and quotes
        cleaned = cleaned.encode().decode("unicode_escape")

        # Convert to Python dict
        data = json.loads(cleaned)
        return data

    new = clean_json(raw_text=response)

    # --- 5. Convert to DataFrame and load to Postgres ---

    def dict_to_dataframe(data: dict) -> pd.DataFrame:

        rows = []
        for categoria, subcategorias in data.items():
            for sub in subcategorias:
                rows.append({"category": categoria, "subcategory": sub})

        return pd.DataFrame(rows)

    df_categories = dict_to_dataframe(new)

    table_name = 'dim_categories_ai'

    conn = Connection.get("tekne-db")

    if conn.get_uri().startswith('postgres://'):
        conn_uri = conn.get_uri().replace('postgres://', 'postgresql+psycopg2://')
    else:
        conn_uri = conn.get_uri()

    engine = create_engine(conn_uri)

    with engine.begin() as conn:
        full_table = f'viz."{table_name}"'
        conn.execute(text(f'TRUNCATE TABLE {full_table};'))

        df_categories.to_sql(
            table_name,
            con=conn,
            schema="viz",
            if_exists="append",
            index=False,
            method="multi",
            chunksize=1000
            )