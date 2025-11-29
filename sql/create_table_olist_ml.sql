CREATE SCHEMA IF NOT EXISTS viz;

CREATE TABLE IF NOT EXISTS viz.fct_forecast_sales (
    date date,
    predicted_sales double precision
);
