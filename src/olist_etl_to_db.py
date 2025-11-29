from airflow.sdk import Connection
import pandas as pd
from sqlalchemy import create_engine, text
import os

def load_csvs_to_postgres():
    data_path = "/opt/airflow/data/"

    for file in os.listdir(data_path):
        if file.endswith('.csv'):
            print(f"Found CSV file: {file}")
    
    datasets = {
        'dim_customers': pd.read_csv(f"{data_path}/olist_customers_dataset.csv"),
        'dim_geolocation': pd.read_csv(f"{data_path}/olist_geolocation_dataset.csv"),
        'fct_order_items': pd.read_csv(f"{data_path}/olist_order_items_dataset.csv"),
        'fct_payments': pd.read_csv(f"{data_path}/olist_order_payments_dataset.csv"),
        'fct_reviews': pd.read_csv(f"{data_path}/olist_order_reviews_dataset.csv"),
        'fct_orders': pd.read_csv(f"{data_path}/olist_orders_dataset.csv"),
        'dim_products': pd.read_csv(f"{data_path}/olist_products_dataset.csv"),
        'dim_sellers': pd.read_csv(f"{data_path}/olist_sellers_dataset.csv"),
        'dim_categories': pd.read_csv(f"{data_path}/product_category_name_translation.csv"),
    }

    def transform_product_dataframe():

        # --- 0. Read source dataframe ---
        df_prd = datasets.get('dim_products')
        df_cat = datasets.get('dim_categories')

        # --- 1. Clean product category names ---
        df_prd['product_category_name'] = (df_prd['product_category_name'].fillna('unknown'))
        df_prd['product_photos_qty'] = (df_prd['product_photos_qty'].fillna('0').astype(int))    
                
        # --- 2. Remove products with non-positive dimensions or weight ---
        cols = ['product_weight_g', 'product_length_cm', 'product_height_cm', 'product_width_cm']
        
        for col in cols:
            df_prd = df_prd[df_prd[col] > 0]
        
        # --- 3. Standardize product category names ---

        df_prd['product_category_name'] = (
            df_prd['product_category_name']
            .str.replace('_', ' ')
            .str.lower()
            .str.replace(r'\d+', '', regex=True)
            .str.strip()
        )

        df_cat['product_category_name'] = (
            df_cat['product_category_name']
            .str.replace('_', ' ')
            .str.lower()
            .str.replace(r'\d+', '', regex=True)
            .str.strip()
        )
        
        df_cat['product_category_name_english'] = (
            df_cat['product_category_name_english']
            .str.replace('_', ' ')
            .str.lower()
            .str.replace(r'\d+', '', regex=True)
            .str.strip()
        )

        # -- 4. Remove duplicate categories ---
        df_cat = df_cat.drop_duplicates(subset=['product_category_name'])

        # --- 5. Save back into datasets ---
        datasets['dim_products'] = df_prd
        datasets['dim_categories'] = df_cat

    transform_product_dataframe()

    
    def transform_order_dataframe():
        
        # --- 0. Read source dataframe ---
        df_orders = datasets.get('fct_orders')

        # --- 1. Convert columns to datetime ---
        date_cols = [
            'order_purchase_timestamp',
            'order_approved_at',
            'order_delivered_carrier_date',
            'order_delivered_customer_date',
            'order_estimated_delivery_date'
            ]

        for col in date_cols:
            df_orders[col] = pd.to_datetime(df_orders[col])

        # --- 2. Isin customers
        df_customers = datasets.get('dim_customers')
        df_orders = df_orders[df_orders['customer_id'].isin(df_customers['customer_id'])]

        # --- 3. Save back into datasets ---
        datasets['fct_orders'] = df_orders

    transform_order_dataframe()


    def transform_payments_dataframe():
        
        # --- 0. Read source dataframe ---
        df_payments = datasets.get('fct_payments')

        # --- 1. Convert columns to datetime ---
        df_payments = df_payments[df_payments['payment_value'] >= 0]
        
        # --- 2. Save back into datasets ---
        datasets['fct_payments'] = df_payments

    transform_payments_dataframe()

    
    def transform_order_items_dataframe():
        
        # --- 0. Read source dataframe ---
        df_order_items = datasets.get('fct_order_items')

        # --- 1. Convert columns to datetime ---
        df_order_items = df_order_items[df_order_items['price'] > 0]

        # --- 2. Isin orders
        df_orders = datasets.get('fct_orders')
        df_order_items = df_order_items[df_order_items['order_id'].isin(df_orders['order_id'])]
        
        # --- 3. Save back into datasets ---
        datasets['fct_order_items'] = df_order_items

    transform_order_items_dataframe()

    
    def transform_geolocation_dataframe():
        
        # --- 0. Read source dataframe ---
        df_geo = datasets.get('dim_geolocation')
        df_cus = datasets.get('dim_customers')
        df_sel = datasets.get('dim_sellers')
        
        # --- 1. Remove lat and lng outliers ---
        
        '''
        Brazils most Northern spot is at 5 deg 16′ 27.8″ N latitude.;
        it’s most Western spot is at 73 deg, 58′ 58.19″W Long.
        It’s most southern spot is at 33 deg, 45′ 04.21″ S Latitude.
        It’s most Eastern spot is 34 deg, 47′ 35.33″ W Long.
        '''
        
        df_geo = df_geo[df_geo.geolocation_lat <= 5.27438888]
        df_geo = df_geo[df_geo.geolocation_lng >= -73.98283055]
        df_geo = df_geo[df_geo.geolocation_lat >= -33.75116944]
        df_geo = df_geo[df_geo.geolocation_lng <=  -34.79314722]

        # --- 2. Filter geolocation to only ZIP prefixes in customers or sellers ---
        set_zip_cus = set(df_cus["customer_zip_code_prefix"].astype(str).str.strip())
        set_zip_sel = set(df_sel["seller_zip_code_prefix"].astype(str).str.strip())
        set_zip_union = set_zip_cus.union(set_zip_sel)

        df_geo = df_geo[df_geo["geolocation_zip_code_prefix"].astype(str).str.strip().isin(set_zip_union)]

        # --- 3. Aggregate lat/lng averages per state and ZIP prefix ---
        df_summary = (
            df_geo[['geolocation_zip_code_prefix', 'geolocation_lat', 'geolocation_lng']]
            .groupby(['geolocation_zip_code_prefix'], as_index=False)
            .agg({'geolocation_lat': 'mean', 'geolocation_lng': 'mean'})
        )

        # --- 4. Add geolocation city and state from customers and sellers tables ---

        df_cus = df_cus[['customer_zip_code_prefix', 'customer_city', 'customer_state']]
        df_sel = df_sel[['seller_zip_code_prefix', 'seller_city', 'seller_state']]

        df_cus = df_cus.rename(columns={
            'customer_zip_code_prefix': 'geolocation_zip_code_prefix',
            'customer_city': 'geolocation_city',
            'customer_state': 'geolocation_state'})
        
        df_sel = df_sel.rename(columns={
            'seller_zip_code_prefix': 'geolocation_zip_code_prefix',
            'seller_city': 'geolocation_city',
            'seller_state': 'geolocation_state'})
        
        df_locations = pd.concat([df_cus, df_sel], ignore_index=True)

        df_locations['geolocation_city'] = df_locations['geolocation_city'].str.extract(r'^([^.,\-\\/]+)')

        df_state = (
            df_locations.groupby(['geolocation_zip_code_prefix','geolocation_state'])
            .size()
            .reset_index(name='state_count')
        ).sort_values(by=['geolocation_zip_code_prefix', 'state_count'], ascending=[True, False])

        df_state['rank_by_count'] = (
            df_state.groupby('geolocation_zip_code_prefix')['state_count']
            .rank(method='first', ascending=False)
        )

        df_state = df_state[df_state['rank_by_count'] == 1].drop(columns=['rank_by_count', 'state_count'])

        df_city = (
            df_locations.groupby(['geolocation_zip_code_prefix','geolocation_city'])
            .size()
            .reset_index(name='city_count')
        ).sort_values(by=['geolocation_zip_code_prefix', 'city_count'], ascending=[True, False])

        df_city['rank_by_count'] = (
            df_city.groupby('geolocation_zip_code_prefix')['city_count']
            .rank(method='first', ascending=False)
        )

        df_city = df_city[df_city['rank_by_count'] == 1].drop(columns=['rank_by_count', 'city_count'])

        df_locations = pd.merge(
            df_city,
            df_state,
            on='geolocation_zip_code_prefix',
            how='inner'
        )

        df_geo = pd.merge(
            df_summary,
            df_locations,
            on='geolocation_zip_code_prefix',
            how='left'
        )
        
        # --- 5. Save back into datasets ---
        datasets['dim_geolocation'] = df_geo

    transform_geolocation_dataframe()

    conn = Connection.get("tekne-db")

    if conn.get_uri().startswith('postgres://'):
        conn_uri = conn.get_uri().replace('postgres://', 'postgresql+psycopg2://')
    else:
        conn_uri = conn.get_uri()

    engine = create_engine(conn_uri)

    with engine.begin() as conn:
        for table_name, df in datasets.items():
            print(f'Loading {table_name} with {len(df)} records')

            full_table = f'viz."{table_name}"'
            conn.execute(text(f'TRUNCATE TABLE {full_table};'))

            # Use the same connection, and bulk insert
            df.to_sql(
                table_name,
                con=conn,
                schema="viz",
                if_exists="append",
                index=False,
                method="multi",   # batch INSERTs
                chunksize=1000    # avoids memory bloat
            )