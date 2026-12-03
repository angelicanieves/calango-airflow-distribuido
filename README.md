# Calango Investimentos — Airflow distribuído (CeleryExecutor)

Atividade 02 — Orquestração de Workflows. Pipeline que captura **Users**, **Products**
e **Carts** da [FakeStore API](https://fakestoreapi.com/docs) em paralelo, grava a camada
bronze no PostgreSQL e roda sobre uma estrutura **distribuída**: CeleryExecutor + Redis +
N workers, com **autoscaling** entre 1 e 5 workers.

## Arquitetura

```mermaid
flowchart LR
  subgraph Airflow
    WS[webserver :8080] --- SCH[scheduler]
  end
  SCH -- enfileira tasks --> R[(Redis<br/>broker)]
  R --> W1[worker 1]
  R --> W2[worker 2]
  R --> WN[worker N ... 5]
  W1 & W2 & WN --> PG[(PostgreSQL<br/>analítico :5433)]
  FL[Flower :5555] -. monitora .-> R
  AS[autoscaler.py<br/>no host] -. lê demanda .-> META[(PostgreSQL<br/>metadados)]
  AS -. docker compose --scale .-> W1
```

DAG `captura_marketplace_calango`: três ramos independentes (paralelos) e um fan-in.

```
capturar_users    -> salvar_users    \
capturar_products -> salvar_products  >-> resumo
capturar_carts    -> salvar_carts    /
```

Cada `capturar_*` simula 20 s de processamento (`TEMPO_PROCESSAMENTO_SIMULADO_S`).

## Passo a passo

> Rode todos os comandos na pasta do projeto. Docker Desktop precisa estar aberto.

```powershell
# 1) Subir os serviços (3 workers fixos por padrão) — evidência: carregamento dos serviços
docker compose up -d
docker compose ps
```
Airflow: http://localhost:8080 (`admin` / `admin`) · Flower: http://localhost:5555

```powershell
# 2) Interromper e destruir os workers
docker compose stop airflow-worker
docker compose rm -f airflow-worker
docker compose ps

# 3) Workers dinâmicos: subir com 5
docker compose up -d --scale airflow-worker=5
docker compose ps

# 4) Sem derrubar os serviços, reduzir para 2
docker compose up -d --no-deps --no-recreate --scale airflow-worker=2 airflow-worker
docker compose ps
```

### 5) Autoscaling + pico

```powershell
# a) começar com o mínimo (1 worker)
docker compose up -d --no-deps --no-recreate --scale airflow-worker=1 airflow-worker

# b) terminal 1: autoscaler (deixe rodando; Ctrl+C para encerrar)
python autoscaler/autoscaler.py

# c) terminal 2: dispara 5 execuções ao mesmo tempo
docker compose exec -T airflow-webserver python /opt/airflow/scripts/disparar_pico.py --runs 5
```
O log fica em `evidencias/autoscaler.log`.

### Conferir os dados
```powershell
docker exec -it calango-analitico-db psql -U calango -d marketplace -c "SELECT 'users' t, COUNT(*) FROM raw_users UNION ALL SELECT 'products', COUNT(*) FROM raw_products UNION ALL SELECT 'carts', COUNT(*) FROM raw_carts;"
```
Mesmo depois de várias runs, as contagens não crescem (UPSERT por `id`).

## Abordagem de autoscaling

**Em que informação se baseia.** Na *demanda pendente*: quantidade de task instances em
estado `queued` + `running`, lida no banco de metadados do Airflow a cada 5 s. É um sinal
direto de "trabalho esperando ou em andamento" e é a mesma métrica que o KEDA usa no Helm
chart oficial do Airflow para workers Celery.

**Quanto escalar.** `alvo = clamp(ceil(demanda / 2), 1, 5)`, onde 2 é a quantidade de
tasks simultâneas por worker (`WORKER_CONCURRENCY`). Limites da diretoria: mínimo 1, máximo 5.

**Quando aumenta.** Imediatamente: se `alvo > workers atuais`, sobe até o alvo (ex.: 5 runs ×
3 capturas = 15 tasks → alvo 5).

**Quando diminui.** Só depois de 30 s seguidos com `alvo < atual` (cooldown), removendo 1 worker
por vez. Se a demanda voltar durante o cooldown, a descida é cancelada. Isso evita oscilação
("flapping") entre picos curtos.

**Sem perda de trabalho.** O worker removido recebe SIGTERM e faz *warm shutdown* do Celery:
para de aceitar tasks novas, **termina as que estão rodando** e só então sai. Para isso o
compose usa `DUMB_INIT_SETSID=0` e `stop_grace_period: 120s` (maior que a task mais longa, ~20 s).
Mensagens reservadas e ainda não iniciadas voltam ao broker (Redis) e outro worker as executa.

**Alternativas consideradas.**

| Alternativa | Por que não |
|---|---|
| `celery worker --autoscale=max,min` | Escala *processos dentro de um container*, não containers/workers; limitado à máquina do worker. |
| KEDA / HPA no Kubernetes | É a solução de produção ideal (mesma fórmula), mas exige cluster Kubernetes; fora do escopo com Docker Compose. |
| Escala por CPU/memória | As tasks são I/O-bound (esperam API): a CPU fica baixa mesmo com fila grande. |
| Escala agendada (cron) | Não acompanha a demanda real; erra se o pico mudar de horário. |
| Tamanho da fila no Redis | Alternativa válida, mas não enxerga tasks em execução (`running`). |

**Limitações conhecidas.** O compose remove as réplicas de maior índice, sem escolher as
ociosas: a segurança vem do warm shutdown, não da escolha do worker. Em produção, vale também
um `terminationGracePeriod` maior que a task mais longa e, para tasks muito longas, drenar
workers ociosos primeiro.

## Estrutura

```
.
├── docker-compose.yml              # Celery + Redis + Flower + workers escaláveis
├── sql/init.sql                    # tabelas bronze
├── dags/
│   ├── captura_marketplace_calango.py
│   └── calango/{api.py,repository.py}
├── autoscaler/autoscaler.py        # decisão de escala (roda no host)
├── scripts/disparar_pico.py        # dispara N runs simultâneas
├── tests/test_autoscaler.py        # testes da lógica de decisão
└── evidencias/                     # logs do autoscaler e prints
```
