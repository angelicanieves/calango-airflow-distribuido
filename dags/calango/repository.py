"""Gravação na camada bronze (PostgresHook + Connection do Airflow)."""
from __future__ import annotations

import json
import logging

log = logging.getLogger(__name__)

POSTGRES_CONN_ID = "postgres_marketplace"   # criada pelo serviço airflow-init

# Whitelist: o nome da tabela nunca vem de fora, então não há SQL injection.
TABELAS = {"users": "raw_users", "products": "raw_products", "carts": "raw_carts"}


def upsert_bronze(recurso: str, registros: list[dict], run_id: str) -> int:
    """UPSERT idempotente por `id`, em uma única transação."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    tabela = TABELAS[recurso]
    sql = f"""
        INSERT INTO {tabela} (id, payload, run_id)
        VALUES (%s, %s::jsonb, %s)
        ON CONFLICT (id) DO UPDATE SET
            payload     = EXCLUDED.payload,
            run_id      = EXCLUDED.run_id,
            ingerido_em = now()
    """
    # Ordenar por id evita deadlock quando várias runs gravam ao mesmo tempo
    # (todas travam as linhas na mesma ordem).
    linhas = [(r["id"], json.dumps(r), run_id)
              for r in sorted(registros, key=lambda r: r["id"])]

    conn = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
    try:
        with conn:                      # COMMIT se ok, ROLLBACK se der erro
            with conn.cursor() as cur:
                cur.executemany(sql, linhas)
    finally:
        conn.close()

    log.info("%s: %d registros gravados em %s", recurso, len(linhas), tabela)
    return len(linhas)
