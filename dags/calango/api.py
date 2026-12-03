"""Cliente da FakeStore API (Users, Products e Carts)."""
from __future__ import annotations

import logging

log = logging.getLogger(__name__)

BASE_URL = "https://fakestoreapi.com"
RECURSOS = ("users", "products", "carts")


def buscar_recurso(recurso: str) -> list[dict]:
    """GET /<recurso>. Qualquer erro é relançado para acionar o retry do Airflow."""
    import requests

    if recurso not in RECURSOS:
        raise ValueError(f"Recurso desconhecido: {recurso!r}")

    try:
        resposta = requests.get(
            f"{BASE_URL}/{recurso}",
            timeout=15,
            headers={"User-Agent": "Mozilla/5.0 (Calango data pipeline)",
                     "Accept": "application/json"},
        )
        resposta.raise_for_status()
        dados = resposta.json()
    except (requests.RequestException, ValueError) as erro:
        log.error("Falha ao consultar /%s: %s", recurso, erro)
        raise  # sem o raise o Airflow marcaria a task como sucesso

    if not isinstance(dados, list) or not dados:
        raise ValueError(f"Resposta inesperada ou vazia em /{recurso}")
    return dados
