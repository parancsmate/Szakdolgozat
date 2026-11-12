CREATE SCHEMA IF NOT EXISTS staging;

CREATE SCHEMA IF NOT EXISTS dwh;

CREATE SCHEMA IF NOT EXISTS hst;

CREATE SCHEMA IF NOT EXISTS control;

CREATE SCHEMA IF NOT EXISTS mapping;





CREATE DATABASE airflow;



CREATE TABLE control.etl_runs (
    run_id          VARCHAR(250) PRIMARY KEY,
    started_at      TIMESTAMP NOT NULL,
    finished_at     TIMESTAMP,
    status          VARCHAR(20) NOT NULL
);

CREATE TABLE control.etl_steps (
    step_id         BIGSERIAL PRIMARY KEY,
    run_id          VARCHAR(250) NOT NULL REFERENCES control.etl_runs (run_id),
    layer           VARCHAR(20) NOT NULL,
    step_type       VARCHAR(20) NOT NULL,
    step_name       VARCHAR(250) NOT NULL,
    status          VARCHAR(20) NOT NULL,
    rows_affected   INTEGER,
    started_at      TIMESTAMP,
    finished_at     TIMESTAMP,
    message         TEXT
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
    snapshot_date   VARCHAR
);

CREATE TABLE staging.stores (
    store_id        VARCHAR,
    store_name      VARCHAR,
    store_type      VARCHAR,
    region_id       VARCHAR,
    snapshot_date   VARCHAR
);

CREATE TABLE staging.loyalty_customers (
    customer_id     VARCHAR,
    first_name      VARCHAR,
    last_name       VARCHAR,
    gender          VARCHAR,
    birth_date      VARCHAR,
    region_id       VARCHAR,
    snapshot_date   VARCHAR
);

CREATE TABLE staging.products (
    product_id      VARCHAR,
    product_code    VARCHAR,
    category        VARCHAR,
    unit_price      VARCHAR,
    is_active       VARCHAR,
    snapshot_date   VARCHAR
);

CREATE TABLE staging.promotions (
    promotion_id    VARCHAR,
    product_id      VARCHAR,
    discount_percent VARCHAR,
    promotion_name  VARCHAR,
    start_date      VARCHAR,
    end_date        VARCHAR,
    snapshot_date   VARCHAR
);

CREATE TABLE staging.regions (
    region_id       VARCHAR,
    country         VARCHAR,
    city            VARCHAR,
    snapshot_date   VARCHAR
);


CREATE ROLE web_reader LOGIN PASSWORD 'web_reader';

GRANT CONNECT ON DATABASE retail_dwh TO web_reader;

GRANT USAGE ON SCHEMA staging, hst, dwh, mapping, control TO web_reader;

GRANT SELECT ON ALL TABLES IN SCHEMA staging, hst, dwh, mapping, control TO web_reader;

ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA staging, hst, dwh, mapping, control
    GRANT SELECT ON TABLES TO web_reader;
