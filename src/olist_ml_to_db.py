# Standard Library
import numpy as np
import pandas as pd

# Machine Learning
from lightgbm import LGBMRegressor
from sklearn.linear_model import LinearRegression
from sklearn.model_selection import train_test_split
import lightgbm as lgb

# Time Series
from statsmodels.tsa.statespace.sarimax import SARIMAX

# Database
from sqlalchemy import create_engine, text

# Airflow
from airflow.sdk import Connection

def load_ml_to_postgres():

    # --- 1. Load Data ---

    data_path = "/opt/airflow/data/"

    orders = pd.read_csv(f"{data_path}/olist_orders_dataset.csv")
    order_items = pd.read_csv(f"{data_path}/olist_order_items_dataset.csv")

    orders_small = orders[["order_id", "order_purchase_timestamp"]]
    items_small = order_items[["order_id", "price"]]

    df = (
        orders_small
        .merge(items_small, on="order_id", how="inner")
    )
    df["order_purchase_timestamp"] = pd.to_datetime(df["order_purchase_timestamp"])
    df["order_date"] = df["order_purchase_timestamp"].dt.date

    daily_sales = (
        df.groupby("order_date")["price"]
        .sum()
        .rename("daily_revenue")
        .to_frame()
    )

    daily_sales.index = pd.to_datetime(daily_sales.index)
    daily_sales = (
        daily_sales
        .asfreq("D")
        .fillna(0.0)
    )

    # --- 2. Feature Engineering ---    
    def make_calendar_features(df: pd.DataFrame) -> pd.DataFrame:
        data = df.copy().rename(columns={"daily_revenue": "y"})
        idx = data.index
        data["dayofweek"] = idx.dayofweek
        data["dayofmonth"] = idx.day
        data["dayofyear"] = idx.dayofyear
        data["weekofyear"] = idx.isocalendar().week.astype(int)
        data["month"] = idx.month
        data["year"] = idx.year
        data["is_weekend"] = data["dayofweek"].isin([5, 6]).astype(int)
        data["sin_dayofyear"] = np.sin(2 * np.pi * data["dayofyear"] / 365)
        data["cos_dayofyear"] = np.cos(2 * np.pi * data["dayofyear"] / 365)
        return data

    feature_cols = [
        "dayofweek",
        "dayofmonth",
        "dayofyear",
        "weekofyear",
        "month",
        "year",
        "is_weekend",
        "sin_dayofyear",
        "cos_dayofyear"
    ]

    HORIZON_DAYS = 365
    cutoff_date = daily_sales.index.max() - pd.Timedelta(days=HORIZON_DAYS)

    train = daily_sales[daily_sales.index <= cutoff_date]
    valid = daily_sales[daily_sales.index > cutoff_date]

    train_feat = make_calendar_features(train)
    valid_feat = make_calendar_features(valid)

    X_train, y_train = train_feat[feature_cols], train_feat["y"]
    X_valid, y_valid = valid_feat[feature_cols], valid_feat["y"]

    # --- 3. Train Models ---
    lin_reg = LinearRegression()
    lin_reg.fit(X_train, y_train)

    lgbm = LGBMRegressor(
        n_estimators=500,
        learning_rate=0.05,
        subsample=0.9,
        colsample_bytree=0.9,
        random_state=42
    )
    lgbm.fit(X_train, y_train)

    sarimax = SARIMAX(
        train["daily_revenue"],
        order=(1, 1, 1),
        seasonal_order=(1, 0, 0, 30),
        enforce_stationarity=False,
        enforce_invertibility=False
    ).fit(disp=False, maxiter=50)

    # --- 4. Forecast on Validation Set ---
    full_feat = make_calendar_features(daily_sales)
    X_full, y_full = full_feat[feature_cols], full_feat["y"]

    lgbm_full = LGBMRegressor(
        n_estimators=500,
        learning_rate=0.05,
        subsample=0.9,
        colsample_bytree=0.9,
        random_state=42
    )
    lgbm_full.fit(X_full, y_full)

    lin_reg_full = LinearRegression()
    lin_reg_full.fit(X_full, y_full)

    last_date = daily_sales.index.max()
    future_dates = pd.date_range(start=last_date + pd.Timedelta(days=1), periods=HORIZON_DAYS, freq="D")
    future_df = pd.DataFrame(index=future_dates)
    future_df["daily_revenue"] = np.nan

    future_feat = make_calendar_features(future_df)
    X_future = future_feat[feature_cols]

    future_pred_lr = lin_reg_full.predict(X_future)
    future_pred_lgbm = lgbm_full.predict(X_future)

    sarimax_full = SARIMAX(
        daily_sales["daily_revenue"],
        order=(1, 1, 1),
        seasonal_order=(1, 0, 0, 30),
        enforce_stationarity=False,
        enforce_invertibility=False
    ).fit(disp=False, maxiter=50)

    future_pred_arima = sarimax_full.get_forecast(steps=HORIZON_DAYS).predicted_mean

    # --- 5. Prepare DataFrame ---
    future_predictions = {
        "date": future_dates,
        "pred_linear_regression": future_pred_lr,
        "pred_lightgbm": future_pred_lgbm,
        "pred_sarimax": future_pred_arima.values
    }

    ml_sales = pd.DataFrame(future_predictions)

    # --- 6. Load to Postgres ---
    conn = Connection.get("tekne-db")

    if conn.get_uri().startswith("postgres://"):
        conn_uri = conn.get_uri().replace("postgres://", "postgresql+psycopg2://")
    else:
        conn_uri = conn.get_uri()

    engine = create_engine(conn_uri)

    table_name = "fct_forecast_sales"
    schema_name = "viz"
    full_table = f'{schema_name}."{table_name}"'

    truncate_statement = f"""
    DO $$
    BEGIN
        IF EXISTS (
            SELECT 1 
            FROM pg_tables 
            WHERE schemaname = '{schema_name}' 
            AND tablename = '{table_name.lower()}'
        ) THEN
            EXECUTE 'TRUNCATE TABLE {full_table} RESTART IDENTITY;';
        END IF;
    END $$;
    """

    with engine.begin() as conn:
        print(f"Loading {table_name} with {len(ml_sales)} records")
        conn.execute(text(truncate_statement))

        ml_sales.to_sql(
            table_name,
            con=conn,
            schema=schema_name,
            if_exists="append",
            index=False,
            method="multi",
            chunksize=1000
        )