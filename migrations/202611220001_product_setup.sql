CREATE TABLE product_setup (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    claimed boolean NOT NULL DEFAULT false,
    code_hash bytea,
    code_expires_at timestamptz
);

INSERT INTO product_setup DEFAULT VALUES;

CREATE TABLE product_users (
    id uuid PRIMARY KEY,
    tenant_id text NOT NULL REFERENCES tenants,
    username text NOT NULL UNIQUE,
    password_hash text NOT NULL
);

CREATE TABLE product_sessions (
    token_hash bytea PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES product_users ON DELETE CASCADE,
    expires_at timestamptz NOT NULL
);

CREATE INDEX product_sessions_expiry ON product_sessions (expires_at);
