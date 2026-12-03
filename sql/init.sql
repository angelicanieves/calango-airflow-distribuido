-- Camada BRONZE da base analítica: guarda o JSON bruto de cada registro.
-- PRIMARY KEY (id) + UPSERT = reprocessar nunca duplica.

CREATE TABLE IF NOT EXISTS raw_users (
    id          INTEGER     PRIMARY KEY,
    payload     JSONB       NOT NULL,
    run_id      TEXT,
    ingerido_em TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw_products (
    id          INTEGER     PRIMARY KEY,
    payload     JSONB       NOT NULL,
    run_id      TEXT,
    ingerido_em TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw_carts (
    id          INTEGER     PRIMARY KEY,
    payload     JSONB       NOT NULL,
    run_id      TEXT,
    ingerido_em TIMESTAMPTZ NOT NULL DEFAULT now()
);
