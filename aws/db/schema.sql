-- Execute as the RDS owner inside one transaction.
CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS stage;
CREATE SCHEMA IF NOT EXISTS quality;
CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS audit.batch (
    batch_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    delivery_date date NOT NULL,
    manifest_key text NOT NULL,
    manifest_version text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (manifest_key, manifest_version)
);
CREATE TABLE IF NOT EXISTS audit.attempt (
    attempt_id uuid PRIMARY KEY,
    batch_id bigint NOT NULL REFERENCES audit.batch,
    started_at timestamptz NOT NULL DEFAULT now(),
    ended_at timestamptz,
    status text NOT NULL CHECK (status IN ('running','failed','committed')),
    error_code text
);
CREATE TABLE IF NOT EXISTS audit.file (
    file_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id bigint NOT NULL REFERENCES audit.batch,
    source_name text NOT NULL,
    object_key text NOT NULL,
    object_version text NOT NULL,
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    expected_rows bigint NOT NULL CHECK (expected_rows >= 0),
    UNIQUE (object_key, object_version),
    UNIQUE (source_name, sha256)
);
CREATE TABLE IF NOT EXISTS audit.reconciliation (
    attempt_id uuid REFERENCES audit.attempt,
    file_id bigint REFERENCES audit.file,
    source_count bigint NOT NULL CHECK (source_count >= 0),
    accepted bigint NOT NULL CHECK (accepted >= 0),
    rejected bigint NOT NULL CHECK (rejected >= 0),
    duplicates bigint NOT NULL CHECK (duplicates >= 0),
    PRIMARY KEY (attempt_id, file_id),
    CHECK (source_count = accepted + rejected + duplicates)
);
CREATE TABLE IF NOT EXISTS raw.record (
    file_id bigint REFERENCES audit.file,
    source_row bigint CHECK (source_row > 0),
    payload text NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (file_id, source_row)
);
CREATE TABLE IF NOT EXISTS quality.exception (
    file_id bigint,
    source_row bigint,
    disposition text NOT NULL CHECK (disposition IN ('rejected','duplicate')),
    reasons text[] NOT NULL CHECK (cardinality(reasons) > 0),
    PRIMARY KEY (file_id, source_row),
    FOREIGN KEY (file_id, source_row) REFERENCES raw.record
);
-- JDBC landing area. Only this table accepts direct writes from the Glue loader.
CREATE TABLE IF NOT EXISTS stage.incoming (
    attempt_id uuid NOT NULL,
    object_key text NOT NULL,
    object_version text NOT NULL,
    source_row bigint CHECK (source_row > 0),
    payload text NOT NULL,
    PRIMARY KEY (attempt_id, object_key, object_version, source_row)
);
CREATE TABLE IF NOT EXISTS stage.sales (
    file_id bigint, source_row bigint, transaction_id text, transaction_ts timestamp,
    store_id text, customer_id text, product_id text, quantity integer,
    unit_price numeric, discount_pct numeric, payment_method text, channel text,
    gross_amount numeric, net_amount numeric,
    PRIMARY KEY (file_id, source_row), FOREIGN KEY (file_id, source_row) REFERENCES raw.record
);
CREATE TABLE IF NOT EXISTS stage.customers (
    file_id bigint, source_row bigint, customer_id text, customer_name text, city text,
    segment text, signup_date date, email text,
    PRIMARY KEY (file_id, source_row), FOREIGN KEY (file_id, source_row) REFERENCES raw.record
);
CREATE TABLE IF NOT EXISTS stage.products (
    file_id bigint, source_row bigint, product_id text, product_name text, category text,
    unit_cost numeric, list_price numeric, supplier_id text, effective_from date,
    PRIMARY KEY (file_id, source_row), FOREIGN KEY (file_id, source_row) REFERENCES raw.record
);
CREATE TABLE IF NOT EXISTS stage.stores (
    file_id bigint, source_row bigint, store_id text, store_name text, city text, region text, open_date date,
    PRIMARY KEY (file_id, source_row), FOREIGN KEY (file_id, source_row) REFERENCES raw.record
);
CREATE TABLE IF NOT EXISTS stage.suppliers (
    file_id bigint, source_row bigint, supplier_id text, supplier_name text, supplier_city text, risk_tier text,
    PRIMARY KEY (file_id, source_row), FOREIGN KEY (file_id, source_row) REFERENCES raw.record
);
CREATE TABLE IF NOT EXISTS stage.inventory_movements (
    file_id bigint, source_row bigint, movement_id text, movement_ts timestamp, store_id text,
    product_id text, movement_type text, quantity_delta integer, reference_id text,
    PRIMARY KEY (file_id, source_row), FOREIGN KEY (file_id, source_row) REFERENCES raw.record
);
CREATE TABLE IF NOT EXISTS stage.customer_activity (
    file_id bigint, source_row bigint, event_id text, event_ts timestamptz, customer_id text,
    event_type text, device_type text, device_os text, campaign text, source text,
    PRIMARY KEY (file_id, source_row), FOREIGN KEY (file_id, source_row) REFERENCES raw.record
);

CREATE TABLE IF NOT EXISTS audit.delta_outcome (
    file_id bigint,
    source_row bigint,
    entity text NOT NULL,
    business_key text NOT NULL,
    action text NOT NULL CHECK (action IN ('updated','unchanged')),
    PRIMARY KEY (file_id, source_row),
    FOREIGN KEY (file_id, source_row) REFERENCES raw.record
);

REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE TEMPORARY ON DATABASE retailx FROM PUBLIC;
GRANT CONNECT ON DATABASE retailx TO retailx_loader;
GRANT USAGE ON SCHEMA stage TO retailx_loader;
GRANT INSERT, SELECT ON stage.incoming TO retailx_loader;
