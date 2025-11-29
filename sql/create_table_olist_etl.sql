CREATE SCHEMA IF NOT EXISTS viz;

CREATE TABLE IF NOT EXISTS viz.dim_customers (
    customer_id varchar(32),
    customer_unique_id varchar(32),
    customer_zip_code_prefix varchar(5),
    customer_city varchar(32),
    customer_state varchar(2)
);

CREATE TABLE IF NOT EXISTS viz.dim_geolocation (
    geolocation_zip_code_prefix varchar(5),
    geolocation_lat double precision,
    geolocation_lng double precision,
    geolocation_city varchar(38),
    geolocation_state varchar(2)
);

CREATE TABLE IF NOT EXISTS viz.dim_products (
    product_id varchar(32),
    product_category_name varchar(46),
    product_name_lenght numeric(10,2),
    product_description_lenght numeric(10,2),
    product_photos_qty numeric(10,2),
    product_weight_g numeric(10,2),
    product_length_cm numeric(10,2),
    product_height_cm numeric(10,2),
    product_width_cm numeric(10,2)
);

CREATE TABLE IF NOT EXISTS viz.dim_sellers (
    seller_id varchar(32),
    seller_zip_code_prefix varchar(5),
    seller_city varchar(40),
    seller_state varchar(2)
);

CREATE TABLE IF NOT EXISTS viz.dim_categories (
    product_category_name varchar(46),
    product_category_name_english varchar(39)
);

CREATE TABLE IF NOT EXISTS viz.fct_order_items (
    order_id varchar(32),
    order_item_id varchar(2),
    product_id varchar(32),
    seller_id varchar(32),
    shipping_limit_date timestamp,
    price numeric(10,2),
    freight_value numeric(10,2)
);

CREATE TABLE IF NOT EXISTS viz.fct_payments (
    order_id varchar(32),
    payment_sequential varchar(2),
    payment_type varchar(11),
    payment_installments varchar(5),
    payment_value numeric(10,2)
);

CREATE TABLE IF NOT EXISTS viz.fct_reviews (
    review_id varchar(32),
    order_id varchar(32),
    review_score smallint,
    review_comment_title varchar(26),
    review_comment_message varchar(208),
    review_creation_date timestamp,
    review_answer_timestamp timestamp
);

CREATE TABLE IF NOT EXISTS viz.fct_orders (
    order_id varchar(32),
    customer_id varchar(32),
    order_status varchar(11),
    order_purchase_timestamp timestamp,
    order_approved_at timestamp,
    order_delivered_carrier_date timestamp,
    order_delivered_customer_date timestamp,
    order_estimated_delivery_date timestamp
);
