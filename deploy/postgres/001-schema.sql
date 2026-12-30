CREATE TABLE IF NOT EXISTS products (
    product_id text PRIMARY KEY,
    name text NOT NULL,
    category text NOT NULL,
    price_amount numeric(14,2) NOT NULL,
    currency char(3) NOT NULL,
    payload jsonb NOT NULL,
    updated_at timestamptz
);

CREATE TABLE IF NOT EXISTS recommendations (
    client_id text PRIMARY KEY,
    batch_id text NOT NULL,
    product_ids jsonb NOT NULL,
    generated_at timestamptz NOT NULL
);
