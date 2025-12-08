CREATE SCHEMA IF NOT EXISTS viz;

CREATE TABLE IF NOT EXISTS viz.fct_forecast_sales (
    date date,
    pred_linear_regression double precision,
    pred_lightgbm double precision,
    pred_sarimax double precision
);