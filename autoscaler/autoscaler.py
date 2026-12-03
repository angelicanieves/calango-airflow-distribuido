#!/usr/bin/env python3
"""
Autoscaler de workers Celery para o Airflow (rodando com Docker Compose).

SINAL DE DECISÃO: nº de task instances em estado `queued` + `running`
(lido no banco de metadados do Airflow). É a mesma métrica que o KEDA usa no
Helm chart oficial do Airflow para escalar workers Celery.

    workers_alvo = clamp( ceil(demanda / WORKER_CONCURRENCY), MIN, MAX )

  * SOBE na hora, até o alvo (nunca passa de MAX).
  * DESCE devagar: só depois de `cooldown` segundos com alvo < atual, e de
    `passo` em `passo` workers (evita "pisca-pisca" e respeita MIN).
  * SEM PERDA DE TRABALHO: o worker removido recebe SIGTERM (warm shutdown do
    Celery): para de pegar tasks novas, TERMINA as que estão rodando e só então
    sai (o compose dá `stop_grace_period: 120s` para isso).

Roda NO HOST (usa só a biblioteca padrão + o CLI do docker), na pasta do projeto:
    python autoscaler/autoscaler.py
"""
from __future__ import annotations

import argparse
import math
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

SERVICO_WORKER = "airflow-worker"
SQL_DEMANDA = (
    "SELECT state, COUNT(*) FROM task_instance "
    "WHERE state IN ('queued','running') GROUP BY state"
)
ARQUIVO_LOG = Path("evidencias") / "autoscaler.log"


# ── Lógica de decisão (pura: sem Docker, fácil de testar) ────────────────────
@dataclass
class Politica:
    minimo: int = 1
    maximo: int = 5
    concorrencia: int = 2      # deve ser igual a AIRFLOW__CELERY__WORKER_CONCURRENCY
    cooldown_s: int = 30
    passo_descida: int = 1


def parse_demanda(saida: str) -> dict[str, int]:
    """Interpreta a saída do psql (-t -A): linhas no formato 'estado|quantidade'."""
    contagem = {"queued": 0, "running": 0}
    for linha in saida.splitlines():
        estado, sep, qtd = linha.partition("|")
        estado, qtd = estado.strip(), qtd.strip()
        if sep and estado in contagem and qtd.isdigit():
            contagem[estado] = int(qtd)
    return contagem


def calcular_alvo(demanda: int, p: Politica) -> int:
    necessarios = math.ceil(demanda / p.concorrencia) if demanda > 0 else 0
    return max(p.minimo, min(p.maximo, necessarios))


def decidir(atual: int, alvo: int, abaixo_desde: float | None, agora: float,
            p: Politica) -> tuple[int, str, float | None]:
    """Devolve (novo_total_de_workers, ação, abaixo_desde atualizado)."""
    if atual < p.minimo:
        return p.minimo, "GARANTIR_MINIMO", None
    if alvo > atual:
        return alvo, "ESCALAR_ACIMA", None
    if alvo < atual:
        if abaixo_desde is None:
            return atual, "AGUARDAR_COOLDOWN", agora
        if agora - abaixo_desde >= p.cooldown_s:
            return max(alvo, atual - p.passo_descida), "ESCALAR_ABAIXO", agora
        return atual, "AGUARDAR_COOLDOWN", abaixo_desde
    return atual, "MANTER", None


# ── Integração com Docker Compose ────────────────────────────────────────────
def _executar(cmd: list[str], timeout: int = 60) -> str:
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8",
                           errors="replace", timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as erro:
        raise RuntimeError(f"{' '.join(cmd[:4])}...: {erro}") from erro
    if r.returncode != 0:
        raise RuntimeError(r.stderr.strip() or f"código de saída {r.returncode}")
    return r.stdout


def ler_demanda() -> dict[str, int]:
    saida = _executar(["docker", "compose", "exec", "-T", "postgres-meta", "psql",
                       "-U", "airflow", "-d", "airflow", "-t", "-A", "-c", SQL_DEMANDA])
    return parse_demanda(saida)


def contar_workers() -> int:
    saida = _executar(["docker", "compose", "ps", "--status", "running", "-q", SERVICO_WORKER])
    return len([linha for linha in saida.splitlines() if linha.strip()])


def escalar(total: int) -> None:
    """Ajusta o nº de réplicas SEM recriar nem derrubar os outros serviços."""
    _executar(["docker", "compose", "up", "-d", "--no-deps", "--no-recreate",
               "--scale", f"{SERVICO_WORKER}={total}", SERVICO_WORKER], timeout=300)


def registrar(mensagem: str) -> None:
    linha = f"{datetime.now():%Y-%m-%d %H:%M:%S} | {mensagem}"
    print(linha, flush=True)
    ARQUIVO_LOG.parent.mkdir(parents=True, exist_ok=True)
    with ARQUIVO_LOG.open("a", encoding="utf-8") as f:
        f.write(linha + "\n")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--min", type=int, default=1, dest="minimo")
    ap.add_argument("--max", type=int, default=5, dest="maximo")
    ap.add_argument("--concorrencia", type=int, default=2, help="tasks simultâneas por worker")
    ap.add_argument("--intervalo", type=int, default=5, help="segundos entre leituras")
    ap.add_argument("--cooldown", type=int, default=30, help="segundos antes de reduzir")
    ap.add_argument("--passo-descida", type=int, default=1, help="workers removidos por vez")
    ap.add_argument("--dry-run", action="store_true", help="só mostra decisões, não escala")
    a = ap.parse_args()
    p = Politica(a.minimo, a.maximo, a.concorrencia, a.cooldown, a.passo_descida)

    registrar(f"INICIO | min={p.minimo} max={p.maximo} concorrencia={p.concorrencia} "
              f"intervalo={a.intervalo}s cooldown={p.cooldown_s}s dry_run={a.dry_run}")
    abaixo_desde = None
    try:
        while True:
            try:
                d = ler_demanda()
                atual = contar_workers()
            except RuntimeError as erro:
                registrar(f"ERRO de leitura (tentando de novo): {erro}")
                time.sleep(a.intervalo)
                continue

            total = d["queued"] + d["running"]
            alvo = calcular_alvo(total, p)
            novo, acao, abaixo_desde = decidir(atual, alvo, abaixo_desde, time.monotonic(), p)
            extra = f" {atual}->{novo}" if novo != atual else ""
            registrar(f"demanda={total} (queued={d['queued']} running={d['running']}) | "
                      f"workers={atual} | alvo={alvo} | acao={acao}{extra}")

            if novo != atual and not a.dry_run:
                try:
                    escalar(novo)
                except RuntimeError as erro:
                    registrar(f"ERRO ao escalar para {novo}: {erro}")
            time.sleep(a.intervalo)
    except KeyboardInterrupt:
        registrar("FIM | autoscaler encerrado pelo usuário")


if __name__ == "__main__":
    main()
