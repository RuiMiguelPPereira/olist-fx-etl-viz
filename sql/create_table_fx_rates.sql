CREATE SCHEMA IF NOT EXISTS viz;

CREATE TABLE IF NOT EXISTS viz.dim_fx_rates (
    base_currency char(3),
    other_currency char(3),
    fx_rate double precision,
    extraction_date date
);
