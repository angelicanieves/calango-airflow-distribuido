"""
Captura do marketplace — Calango Investimentos
==============================================
Três ramos INDEPENDENTES (executam em paralelo, cada task em um worker Celery):

  capturar_users    -> salvar_users    \
  capturar_products -> salvar_products  >-> resumo      (fan-in)
  capturar_carts    -> salvar_carts    /

Cada task de captura "gasta" TEMPO_PROCESSAMENTO_SIMULADO_S segundos (padrão 20)
para simular processamento e tornar o pico visível para o autoscaler.
"""
from __future__ import annotations

import logging
import os
import time
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task

from calango import repository
from calango.api import buscar_recurso

log = logging.getLogger(__name__)

TIMEZONE = "America/Sao_Paulo"
TEMPO_SIMULADO_S = int(os.environ.get("TEMPO_PROCESSAMENTO_SIMULADO_S", "20"))

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 3,
    "retry_delay": timedelta(seconds=15),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=2),
}


def _capturar(recurso: str) -> list[dict]:
    dados = buscar_recurso(recurso)
    log.info("[%s] %d registros recebidos; simulando processamento de %ds",
             recurso, len(dados), TEMPO_SIMULADO_S)
    time.sleep(TEMPO_SIMULADO_S)
    return dados          # pequeno (<= 20 registros): seguro para XCom


# ── Captura (1 task por tipo de dado, em paralelo) ───────────────────────────
@task(task_id="capturar_users")
def capturar_users() -> list[dict]:
    return _capturar("users")


@task(task_id="capturar_products")
def capturar_products() -> list[dict]:
    return _capturar("products")


@task(task_id="capturar_carts")
def capturar_carts() -> list[dict]:
    return _capturar("carts")


# ── Persistência ─────────────────────────────────────────────────────────────
@task(task_id="salvar_users")
def salvar_users(registros: list[dict], run_id=None) -> int:
    return repository.upsert_bronze("users", registros, run_id)


@task(task_id="salvar_products")
def salvar_products(registros: list[dict], run_id=None) -> int:
    return repository.upsert_bronze("products", registros, run_id)


@task(task_id="salvar_carts")
def salvar_carts(registros: list[dict], run_id=None) -> int:
    return repository.upsert_bronze("carts", registros, run_id)


# ── Fan-in ───────────────────────────────────────────────────────────────────
@task(task_id="resumo")
def resumo(n_users: int, n_products: int, n_carts: int) -> dict:
    total = {"users": n_users, "products": n_products, "carts": n_carts}
    log.info("Captura concluída: %s", total)
    return total


@dag(
    dag_id="captura_marketplace_calango",
    description="Users, Products e Carts (FakeStore API) -> PostgreSQL, em paralelo",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz=TIMEZONE),
    catchup=False,
    max_active_runs=10,        # permite o pico: várias runs ao mesmo tempo
    max_active_tasks=32,
    default_args=DEFAULT_ARGS,
    tags=["calango", "celery", "atividade-02"],
    doc_md=__doc__,
)
def captura_marketplace_calango():
    n_users = salvar_users(capturar_users())
    n_products = salvar_products(capturar_products())
    n_carts = salvar_carts(capturar_carts())
    resumo(n_users, n_products, n_carts)


captura_marketplace_calango()
