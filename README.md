# Atividade 02 – Airflow distribuído (CeleryExecutor) com autoscaling de workers

Pipeline Airflow **3.4.0** que coleta **Users, Products e Carts** da [FakeStore API](https://fakestoreapi.com/docs)
em paralelo e grava num **Postgres separado** (`postgres-dados`). Os workers Celery passam de 3 fixos
para escala manual (5 → 2) e, por fim, para **autoscaling automático (mín. 1, máx. 5)** sem perda de trabalho.

## Arquitetura

```mermaid
flowchart LR
  subgraph AF["Airflow 3.4.0"]
    API["api-server :8080"]
    SCH["scheduler"]
    DP["dag-processor"]
    TRG["triggerer"]
  end
  SCH -->|"enfileira tasks"| R[("Redis - broker")]
  R --> W["airflow-worker (1 a 5 containers, concurrency 2)"]
  W -->|"grava bronze e silver"| PD[("postgres-dados - dados de negocio")]
  W -->|"GET"| FS["FakeStore API"]
  SCH --- PM[("postgres - metadados")]
  FL["Flower :5555"] -.->|"monitora"| W
  AS["autoscaler (container com docker.sock)"] -->|"1 le queued+running"| PM
  AS -->|"2 celery inspect: worker ocioso?"| W
  AS -->|"3 docker compose scale / docker stop"| W
```

## Serviços (`docker-compose.yaml`, projeto `fakestore-airflow`)

| Serviço | Função | Profile |
|---|---|---|
| `postgres` | metadados do Airflow | – |
| `postgres-dados` | **dados de negócio** (volume próprio, porta host 5433) | – |
| `redis` | broker Celery | – |
| `airflow-init` | migra o DB e cria o usuário | – |
| `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `airflow-triggerer` | núcleo do Airflow 3 | – |
| `airflow-worker-1/2/3` | **3 workers fixos** (`container_name`) – etapa 2 | `fixo` |
| `airflow-worker` | **worker dinâmico**, sem `container_name`, escalável com `--scale` | `dinamico` |
| `flower` | monitoramento Celery | `flower` |
| `autoscaler` | escala os workers (script Python em container próprio) | `autoscaler` |

Imagens fixadas: `apache/airflow:3.4.0`, `postgres:16.9`, `redis:7.2.11-bookworm`, `docker:27.5.1-cli`.
A conexão do Airflow com o banco de dados vem da variável `AIRFLOW_CONN_FAKESTORE_DW` (`conn_id=fakestore_dw`).

## URLs e credenciais (padrão, só para laboratório)

| | URL | Usuário / senha |
|---|---|---|
| Airflow UI | http://localhost:8080 | `airflow` / `airflow` |
| Flower | http://localhost:5555 | `airflow` / `airflow` (a API do Flower exige basic auth) |
| Postgres de dados | `localhost:5433`, db `fakestore` | `dados` / `dados` |

## A DAG (`dags/fakestore_pipeline.py`)

- TaskFlow (`@dag`/`@task`), **sem `>>`**: `resumo_carga(extract_users(), extract_products(), extract_carts())`.
- `pendulum`, `start_date=pendulum.datetime(2025,1,1, tz="America/Sao_Paulo")`, `catchup=False`,
  `schedule="0 6 * * *"`, `max_active_runs=10`, `retries=2`.
- As 3 extrações são independentes (rodam em paralelo), cada uma com `requests.get(timeout=30)`,
  `time.sleep(params.sleep_segundos)` (default **20 s**, configurável por `conf` ao disparar) e escrita direta em
  `bronze.<entidade>_raw` (JSONB + `carga_ts` + `run_id`). O XCom (via `return`) carrega só `{"entidade","registros"}`
  (maior XCom medido no banco: **63 bytes**).
- `resumo_carga` recebe os 3 retornos e grava `silver.resumo_carga`.
- DDL idempotente (`CREATE ... IF NOT EXISTS`) **serializado por `pg_advisory_xact_lock`**: sem o lock, runs
  simultâneas falham com `UniqueViolation` no catálogo do Postgres (bug real encontrado na etapa 2).

## Como executar cada etapa

```bash
cp .env.example .env     # ajuste FERNET_KEY e JWT; HOST_PROJECT_DIR é preenchido pelos scripts
./scripts/01-subir-fixo.sh          # Etapa 2: 3 workers fixos + 1 execução da DAG
./scripts/02-destruir-workers.sh    # Etapa 3: stop + rm dos workers
./scripts/03-subir-dinamico-5.sh    # Etapa 4: --scale airflow-worker=5
./scripts/04-reduzir-para-2.sh      # Etapa 5: 5 -> 2 sem derrubar nada, com DAG rodando
./scripts/05-subir-autoscaler.sh    # Etapa 6a: sobe o autoscaler
./scripts/06-simular-pico.sh 8 30   # Etapa 6b: 8 runs simultâneas, 30 s por task
./scripts/08-descida-com-tasks-em-execucao.sh  # prova: descida do autoscaler com tasks longas em execução
./scripts/07-coletar-evidencias.sh  # coleta final (log do autoscaler, XCom, estados, dados)
```
Cada script grava a saída em `evidencias/`. Reset total: `docker compose --profile '*' down -v`.

## Sem perda de trabalho (warm shutdown)

`stop_grace_period: 120s` nos workers (maior que a task mais longa). Ao parar um worker o Docker envia **SIGTERM**;
o Celery faz *warm shutdown*: para de consumir da fila e **termina as tasks em execução** antes de sair. O Docker só
mandaria SIGKILL após 120 s. `DUMB_INIT_SETSID=0` faz o SIGTERM chegar ao processo principal do Celery.
Prova (etapa 5): `--scale 5→2` com 6 extrações rodando levou ~43 s para retornar (esperando os workers terminarem) e
todas as tasks terminaram em `success` na primeira tentativa. Camada extra: o autoscaler só remove workers **ociosos**.

## Autoscaling (mín. 1, máx. 5)

**Em que se baseia.** Demanda = nº de task instances em `queued` + `running` no **banco de metadados do Airflow**
(`SELECT count(*) FROM task_instance WHERE state IN ('queued','running')`). É a fonte de verdade do que o
Airflow quer executar: inclui o que está na fila e o que está rodando e não depende do Flower (que só vê eventos
Celery). Alternativa considerada: tamanho da fila no Redis (não enxerga tasks em execução).

**Alvo.** `alvo = clamp(ceil(demanda / concurrency), 1, 5)` com `concurrency = 2`.

**Quando sobe.** Imediatamente, no ciclo (5 s) em que `alvo > workers_atuais`, via
`docker compose up -d --no-deps --no-recreate --scale airflow-worker=<alvo> airflow-worker`.
No teste: demanda 24, 1 worker → alvo 5, ação 1 s após o disparo.

**Quando desce.** Só depois de **60 s contínuos** com `alvo < workers_atuais` (cooldown evita oscilação entre
rajadas). Então remove **somente workers ociosos** (`celery inspect active` e `reserved` vazios dentro do container;
erro de inspeção ⇒ worker mantido) com `docker stop -t 120` + `docker rm` (warm shutdown). Nunca fica abaixo de 1.

**Log de decisões** (cada ciclo): `demanda=X, workers_atuais=Y, alvo=Z, acao=...`, com timestamp
(`evidencias/06d-autoscaler.log`).

**Segurança.** O autoscaler monta `/var/run/docker.sock`: quem controla esse container controla o daemon e,
na prática, tem **root no host**. Aceitável em laboratório; em produção usar um orquestrador (KEDA/HPA), um
proxy de socket com permissões mínimas (ex.: docker-socket-proxy) ou API de nuvem com IAM restrito.
Também há credenciais padrão (`airflow/airflow`) e o autoscaler lê o banco de metadados com o usuário do Airflow.

**Alternativas consideradas**

| Alternativa | Decisão | Motivo |
|---|---|---|
| Celery `--autoscale=max,min` | Não | Escala **processos dentro de um worker** (um container), não containers/workers; não resolve capacidade de host nem tem cooldown/contexto do Airflow. Pode complementar. |
| **KEDA + Helm chart oficial do Airflow (Kubernetes)** | Não aqui; é a solução de **produção** | Escala workers pelo nº de tasks `queued+running` (mesma métrica) e desce com `terminationGracePeriodSeconds`. Exige um cluster K8s, fora do escopo do laboratório em Docker Compose. |
| Docker Swarm | Não | `docker service scale` é manual; Swarm não tem autoscaler nativo; adicionaria um orquestrador só para isso. |
| Autoscaling de nuvem (ECS Service Auto Scaling / ASG) | Não | Ótimo em produção (métricas CloudWatch), mas exige conta/infra de nuvem. |
| Escala por horário (cron 20h–23h) | Não | Previsível mas cego: se o pico mudar de hora, falta ou sobra capacidade; não "acompanha a demanda". Útil como piso complementar. |
| **Script próprio + docker compose (escolhido)** | Sim | Reproduz a lógica do KEDA (métrica = tasks pendentes) em Docker Compose, é transparente e auditável. |

## Troubleshooting

- **Flower 401 / "FLOWER_UNAUTHENTICATED_API"**: use `airflow`/`airflow` (basic auth configurado no compose).
- **Flower lista workers antigos como offline** após escalar para baixo: `docker compose restart flower`.
- **`UniqueViolation ... pg_namespace`** nas extrações: DDL concorrente sem lock (já corrigido na DAG).
- **Autoscaler: erro de volume/caminho**: `HOST_PROJECT_DIR` precisa ser o caminho absoluto no host
  (os scripts preenchem o `.env`); o projeto é montado no mesmo caminho dentro do container.
- **Docker Desktop / pouca memória**: o Airflow recomenda ≥ 4 GB; os testes rodaram com 7,75 GB alocados ao Docker.
- **DAG pausada**: `despausar_dag` nos scripts; ou pela UI. O `schedule` cria uma run agendada ao despausar.
- **Reset**: `docker compose --profile '*' down -v --remove-orphans`.
