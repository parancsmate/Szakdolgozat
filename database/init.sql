CREATE SCHEMA IF NOT EXISTS staging;

CREATE SCHEMA IF NOT EXISTS dwh;

CREATE SCHEMA IF NOT EXISTS hst;

CREATE SCHEMA IF NOT EXISTS control;





CREATE DATABASE airflow;



CREATE TABLE control.etl_runs (
    run_id          BIGSERIAL PRIMARY KEY,
    pipeline_name   VARCHAR(100) NOT NULL,
    start_time      TIMESTAMP NOT NULL,
    end_time        TIMESTAMP,
    status          VARCHAR(20) NOT NULL,
    source_rows     INTEGER,
    processed_rows  INTEGER,
    failed_rows     INTEGER,
    error_message   TEXT
);

CREATE TABLE staging.sales (
    sales_id        VARCHAR,
    sales_date      VARCHAR,
    store_id        VARCHAR,
    customer_id     VARCHAR,
    product_id      VARCHAR,
    promotion_id    VARCHAR,
    quantity        VARCHAR,
    unit_price      VARCHAR,
    total_price     VARCHAR,
    payment_type    VARCHAR,
    load_id         VARCHAR   NOT NULL,
    source_row      INTEGER   NOT NULL,
    loaded_at       TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE staging.stores (
    store_id        VARCHAR,
    store_name      VARCHAR,
    store_type      VARCHAR,
    region_id       VARCHAR,
    load_id         VARCHAR   NOT NULL,
    source_row      INTEGER   NOT NULL,
    loaded_at       TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE staging.loyalty_customers (
    customer_id     VARCHAR,
    first_name      VARCHAR,
    last_name       VARCHAR,
    gender          VARCHAR,
    birth_date      VARCHAR,
    region_id       VARCHAR,
    load_id         VARCHAR   NOT NULL,
    source_row      INTEGER   NOT NULL,
    loaded_at       TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE staging.products (
    product_id      VARCHAR,
    product_code    VARCHAR,
    category        VARCHAR,
    unit_price      VARCHAR,
    is_active       VARCHAR,
    load_id         VARCHAR   NOT NULL,
    source_row      INTEGER   NOT NULL,
    loaded_at       TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE staging.promotions (
    promotion_id    VARCHAR,
    product_id      VARCHAR,
    discount_percent VARCHAR,
    promotion_name  VARCHAR,
    start_date      VARCHAR,
    end_date        VARCHAR,
    load_id         VARCHAR   NOT NULL,
    source_row      INTEGER   NOT NULL,
    loaded_at       TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE staging.regions (
    region_id       VARCHAR,
    country         VARCHAR,
    city            VARCHAR,
    load_id         VARCHAR   NOT NULL,
    source_row      INTEGER   NOT NULL,
    loaded_at       TIMESTAMP NOT NULL DEFAULT now()
);
