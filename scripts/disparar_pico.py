"""Dispara N execuções da DAG AO MESMO TEMPO (simula o pico da Black Friday).

Roda DENTRO do container do webserver (só usa a biblioteca padrão):
    docker compose exec -T airflow-webserver python /opt/airflow/scripts/disparar_pico.py --runs 5
"""
import argparse
import base64
import json
import threading
import urllib.request

DAG_ID = "captura_marketplace_calango"
URL = f"http://localhost:8080/api/v1/dags/{DAG_ID}/dagRuns"
AUTH = "Basic " + base64.b64encode(b"admin:admin").decode()


def disparar(indice: int, barreira: threading.Barrier, resultados: list) -> None:
    barreira.wait()   # todas as threads saem juntas
    req = urllib.request.Request(
        URL, data=json.dumps({"conf": {"disparo": indice}}).encode(),
        headers={"Content-Type": "application/json", "Authorization": AUTH},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            resultados.append(json.load(resp)["dag_run_id"])
    except Exception as erro:  # noqa: BLE001
        resultados.append(f"ERRO: {erro}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=5)
    n = parser.parse_args().runs
    barreira, resultados = threading.Barrier(n), []
    threads = [threading.Thread(target=disparar, args=(i, barreira, resultados)) for i in range(n)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    print(f"{n} execuções disparadas ao mesmo tempo:")
    for r in sorted(resultados):
        print("  -", r)


if __name__ == "__main__":
    main()
