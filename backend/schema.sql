CREATE TABLE IF NOT EXISTS platform_users (
    username TEXT PRIMARY KEY,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('admin', 'data_engineer', 'data_analyst', 'viewer')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS platform_sessions (
    token_hash TEXT PRIMARY KEY,
    username TEXT NOT NULL REFERENCES platform_users(username) ON DELETE CASCADE,
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS platform_queries (
    id TEXT PRIMARY KEY,
    username TEXT NOT NULL REFERENCES platform_users(username),
    trino_user TEXT NOT NULL,
    sql TEXT NOT NULL,
    status TEXT NOT NULL,
    next_uri TEXT,
    columns JSONB NOT NULL,
    rows JSONB NOT NULL,
    stats JSONB NOT NULL,
    truncated BOOLEAN NOT NULL DEFAULT false,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS platform_queries_owner_created
    ON platform_queries (username, created_at DESC);

CREATE TABLE IF NOT EXISTS platform_audit (
    id BIGSERIAL PRIMARY KEY,
    username TEXT NOT NULL,
    action TEXT NOT NULL,
    object_name TEXT NOT NULL,
    correlation_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS platform_ingestion_configs (
    name TEXT PRIMARY KEY,
    config JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
