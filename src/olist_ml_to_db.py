import pandas as pd
from sqlalchemy import create_engine, text
import numpy as np
import lightgbm as lgb
from sklearn.model_selection import train_test_split
from airflow.sdk import Connection

def load_ml_to_postgres():
    
    data_path = "/opt/airflow/data/"

    # read data frames
    reviews = pd.read_csv(f"{data_path}/olist_order_reviews_dataset.csv")
    orders = pd.read_csv(f"{data_path}/olist_orders_dataset.csv")
    products = pd.read_csv(f"{data_path}/olist_products_dataset.csv")
    items = pd.read_csv(f"{data_path}/olist_order_items_dataset.csv")

    # convert to timestamp
    orders['order_purchase_timestamp'] = pd.to_datetime(orders['order_purchase_timestamp'])

    # merge core tables
    df = items.merge(orders, on='order_id', how='left')
    df = df.merge(products, on='product_id', how='left')
    df = df.merge(reviews[['order_id', 'review_score']], on='order_id', how='left')

    # create target daily sales
    df['date'] = df['order_purchase_timestamp'].dt.date
    daily_sales = df.groupby('date')['price'].sum().reset_index()
    daily_sales.rename(columns={'price': 'sales'}, inplace=True)

    # add feature engineering
    daily_sales['date'] = pd.to_datetime(daily_sales['date'])
    daily_sales['day'] = daily_sales['date'].dt.day
    daily_sales['month'] = daily_sales['date'].dt.month
    daily_sales['year'] = daily_sales['date'].dt.year
    daily_sales['dayofweek'] = daily_sales['date'].dt.dayofweek
    daily_sales['is_weekend'] = daily_sales['dayofweek'].isin([5,6]).astype(int)

    # rolling sales for model
    daily_sales['sales_lag_1'] = daily_sales['sales'].shift(1)
    daily_sales['sales_lag_7'] = daily_sales['sales'].shift(7)
    daily_sales['sales_lag_30'] = daily_sales['sales'].shift(30)

    daily_sales['rolling_7'] = daily_sales['sales'].rolling(7).mean()
    daily_sales['rolling_30'] = daily_sales['sales'].rolling(30).mean()

    # drop NA created by lags
    daily_sales = daily_sales.dropna()

    # split train / test

    X = daily_sales.drop(['sales', 'date'], axis=1)
    y = daily_sales['sales']

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.15, shuffle=False
    )

    # train gradient boosting model

    model = lgb.LGBMRegressor(
        objective='regression',
        n_estimators=500,
        learning_rate=0.03,
        max_depth=-1
    )

    model.fit(X_train, y_train)

    # predict sales
    preds = model.predict(X_test)

    # forecast

    df = daily_sales.copy().reset_index(drop=True)

    last_date = df['date'].max()
    future_predictions = []
    n_days = 365

    for _ in range(n_days):
        
        next_date = last_date + pd.Timedelta(days=1)

        new_row = {
            'date': next_date,
            'day': next_date.day,
            'month': next_date.month,
            'year': next_date.year,
            'dayofweek': next_date.dayofweek,
            'is_weekend': int(next_date.dayofweek in [5, 6])
        }

        new_row['sales_lag_1'] = df['sales'].iloc[-1]
        new_row['sales_lag_7'] = df['sales'].iloc[-7] if len(df) >= 7 else df['sales'].iloc[-1]
        new_row['sales_lag_30'] = df['sales'].iloc[-30] if len(df) >= 30 else df['sales'].iloc[-1]

        new_row['rolling_7'] = df['sales'].iloc[-7:].mean() if len(df) >= 7 else df['sales'].mean()
        new_row['rolling_30'] = df['sales'].iloc[-30:].mean() if len(df) >= 30 else df['sales'].mean()

        new_row_df = pd.DataFrame([new_row])

        feature_cols = [col for col in df.columns if col not in ['sales','date']]
        new_row_df = new_row_df[feature_cols]

        predicted_sales = model.predict(new_row_df)[0]

        new_row['sales'] = predicted_sales

        df = pd.concat([df, pd.DataFrame([new_row])], ignore_index=True)

        future_predictions.append({
            'date': next_date,
            'predicted_sales': predicted_sales
        })

        last_date = next_date

    # add dictionary to dataframe
    ml_sales = pd.DataFrame(future_predictions)

    conn = Connection.get("tekne-db")

    if conn.get_uri().startswith('postgres://'):
        conn_uri = conn.get_uri().replace('postgres://', 'postgresql+psycopg2://')
    else:
        conn_uri = conn.get_uri()

    engine = create_engine(conn_uri)

    table_name = 'fct_forecast_sales'
    schema_name = 'viz'  # Define schema for clarity

    # Build the full, quoted table path for use in SQL commands
    full_table = f'{schema_name}."{table_name}"'

    # --- NEW TRUNCATE LOGIC (Incorporating IF EXISTS and RESTART IDENTITY) ---
    # Use a PostgreSQL DO block to conditionally truncate and restart identity
    truncate_statement = f"""
    DO $$
    BEGIN
        -- Check for the table's existence in the system catalog
        IF EXISTS (
            SELECT 1 
            FROM pg_tables 
            WHERE schemaname = '{schema_name}' 
              AND tablename = '{table_name.lower()}' -- Postgres table names are lowercased by default unless quoted
        ) THEN
            -- Execute TRUNCATE with RESTART IDENTITY
            EXECUTE 'TRUNCATE TABLE {full_table} RESTART IDENTITY;';
            RAISE NOTICE 'Table {full_table} truncated and identity restarted.';
        ELSE
            RAISE NOTICE 'Table {full_table} does not exist. Skipping truncation.';
        END IF;
    END $$;
    """
    
    with engine.begin() as conn:
        print(f'Loading {table_name} with {len(ml_sales)} records')
        
        # Execute the conditional TRUNCATE statement
        conn.execute(text(truncate_statement)) 
        
        # Use the same connection, and bulk insert
        ml_sales.to_sql(
            table_name,
            con=conn,
            schema=schema_name,
            if_exists="append",
            index=False,
            method="multi",   # batch INSERTs
            chunksize=1000    # avoids memory bloat
        )