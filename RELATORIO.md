# Atividade 02 – Airflow Distribuído com CeleryExecutor

**Calango Investimentos – pipeline FakeStore API → Postgres, com escala de workers manual e automática**

## 1. Resumo

**Repositório do código:** <https://github.com/PanzariniDaniel/fakestore-airflow>

Foi construído um pipeline no Apache Airflow **3.4.0** (CeleryExecutor, Redis como broker) que coleta **Users, Products e Carts** da FakeStore API em três tasks paralelas e grava os dados num **Postgres separado** (`postgres-dados`). A infraestrutura evoluiu em etapas: 3 workers fixos → destruição dos workers → workers dinâmicos (5) → redução para 2 sem derrubar os serviços → **autoscaling automático (mín. 1, máx. 5 workers)** com base na demanda do Airflow, sem perda de trabalho.

Resultado do teste de pico (8 runs simultâneas, 30 s por task): o autoscaler foi de 1 para 5 workers em ~1 s após o disparo, voltou para 1 após 60 s de demanda baixa, e todas as tasks terminaram em `success` na primeira tentativa. Ao final de todos os testes: **128 task instances e 32 dag runs, todas `success`**. Um teste adicional demonstrou que o autoscaler **não remove workers ocupados**: com tasks de 200 s ainda em execução, ele reduziu a capacidade só nos workers ociosos e as tasks longas terminaram normalmente (seção 8.3).

![Arquitetura](prints/00-arquitetura.png)

| Serviço | Função |
|---|---|
| `postgres` | metadados do Airflow |
| `postgres-dados` | **dados de negócio** (volume próprio) – a "outra estrutura de armazenamento" |
| `redis` | broker do Celery |
| `airflow-init`, `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `airflow-triggerer` | núcleo do Airflow 3 |
| `airflow-worker-1/2/3` (profile `fixo`) | 3 workers fixos, com `container_name` (etapa 2) |
| `airflow-worker` (profile `dinamico`) | worker dinâmico, **sem `container_name`**, escalável com `--scale` (etapas 4–6) |
| `flower` | monitoramento dos workers (login `airflow`/`airflow`) |
| `autoscaler` | container próprio (script Python) que escala os workers |

Imagens com versão fixada (nenhum `latest`): `apache/airflow:3.4.0`, `postgres:16.9`, `redis:7.2.11-bookworm`, `docker:27.5.1-cli`. A conexão do Airflow com o banco de dados vem da variável de ambiente `AIRFLOW_CONN_FAKESTORE_DW`. Ambiente de execução: Docker 29.6.1 / Compose 5.3.0 em macOS (7,75 GB de RAM para o Docker).

**Mapa etapa → script → evidência** (os logs brutos ficam em `evidencias/`):

| Etapa | Script | Log |
|---|---|---|
| 2 – 3 workers fixos | `scripts/01-subir-fixo.sh` | `02-subir-fixo.log` |
| 3 – destruir workers | `scripts/02-destruir-workers.sh` | `03-destruir-workers.log` |
| 4 – 5 workers dinâmicos | `scripts/03-subir-dinamico-5.sh` | `04-subir-dinamico-5.log` |
| 5 – reduzir para 2 | `scripts/04-reduzir-para-2.sh` | `05-reduzir-para-2.log` |
| 6 – autoscaler e pico | `scripts/05-subir-autoscaler.sh`, `06-simular-pico.sh`, `07-coletar-evidencias.sh` | `06a`, `06b.rodadaN`, `06c.rodadaN`, `06d-autoscaler`, `07` |
| 6 – descida com tasks em execução | `scripts/08-descida-com-tasks-em-execucao.sh` | `08-descida-com-tasks-em-execucao.log` |

> **Sobre as evidências.** Os prints são capturas de tela das UIs do Airflow e do Flower e do terminal, exceto: (a) as figuras "Árvore do projeto", "Ordem de carregamento dos serviços", "IDs dos serviços centrais antes e depois" e os dois "Log do autoscaler", que são a saída real dos logs renderizada como imagem; e (b) os Graphs das runs `pico_233054_1` e `longa_000739_1` e os Flower "depois do pico" e "durante a descida", capturados das UIs reais com Chrome headless.

## 2. A DAG (`dags/fakestore_pipeline.py`)

- **TaskFlow API** (`@dag`/`@task`), sem `>>`: as dependências vêm da chamada das funções – `resumo_carga(extract_users(), extract_products(), extract_carts())`.
- **Timezone** `America/Sao_Paulo` com `pendulum`: `start_date=pendulum.datetime(2025, 1, 1, tz="America/Sao_Paulo")`, `catchup=False`, `schedule="0 6 * * *"`, `max_active_runs=10` (permite o pico), `retries=2`.
- **Três extrações independentes e paralelas** (`extract_users`, `extract_products`, `extract_carts`), cada uma com `requests.get(timeout=30)` e `time.sleep` configurável (`params.sleep_segundos`, padrão **20 s**) para simular processamento.
- **XCom pequeno:** cada extração grava direto no Postgres (`bronze.<entidade>_raw`: JSONB + `carga_ts` + `run_id`) e retorna só `{"entidade": "users", "registros": 10}`. Maior XCom medido no banco de metadados: **63 bytes**.
- **`resumo_carga`** recebe os três retornos e grava `silver.resumo_carga`. Há, portanto, duas camadas da arquitetura medalhão (bronze = dado bruto em JSONB; silver = resumo tratado por run); a camada gold ficou fora do escopo. DDL idempotente (`CREATE ... IF NOT EXISTS`) e reexecução do mesmo `run_id` sem duplicar dados.

<div class="pb"></div>

## 3. Etapa 1 – Estrutura do projeto

![Árvore do projeto](prints/01-arvore-do-projeto.png)

## 4. Etapa 2 – Airflow com 3 workers fixos (tarefas 1, 2 e 3)

Os serviços foram carregados **separadamente**, nesta ordem: `airflow-init` → bancos e Redis → scheduler/dag-processor/triggerer/api-server → `airflow-worker-1/2/3` → Flower → execução da DAG.

Resultado (run `etapa2_224458_1`): as 3 extrações iniciaram no **mesmo segundo (22:44:59)** e terminaram entre 22:45:22 e 22:45:23; o `resumo_carga` só iniciou depois (22:45:24). Como cada worker tem concorrência 2, as 3 extrações se distribuíram em 2 workers; somando a run agendada que o Airflow criou ao despausar a DAG, os 3 workers foram usados.

```
 etapa2_224458_1 | extract_products | success | 22:44:59 | 22:45:23
 etapa2_224458_1 | extract_carts    | success | 22:44:59 | 22:45:23
 etapa2_224458_1 | extract_users    | success | 22:44:59 | 22:45:22
 etapa2_224458_1 | resumo_carga     | success | 22:45:24 | 22:45:24
 bronze.users_raw 20 | bronze.products_raw 40 | bronze.carts_raw 14 | silver.resumo_carga 2   (2 runs)
```

![Ordem de carregamento dos serviços (log do script)](prints/02.5-ordem-carregamento.png)
![docker compose ps: 3 workers fixos e demais serviços](prints/02.1-carregamento-servicos.png)
![Graph da run etapa2_224458_1 (todas as tasks success)](prints/02.2-dag-graph.png)
![Gantt e instâncias de tarefa: extrações em paralelo](prints/02.2-dag-gantt.png)
![Flower: 3 workers online](prints/02.3-flower-workers.png)
![Contagem de registros no Postgres de dados](prints/02.4-contagem-banco.png)

## 5. Etapa 3 – Interromper e destruir os workers (tarefa 4)

`docker compose stop` + `rm -f` nos três workers. Prova: `docker ps` sem workers e `docker ps -a | grep worker` vazio; os demais serviços permaneceram `Up`.

![docker ps sem workers; docker ps -a \| grep worker vazio](prints/03.1-terminal.png)
![Flower: workers destruídos aparecem offline (0 online)](prints/03.2-flower-workers-parados.png)

## 6. Etapa 4 – Workers dinâmicos, 5 workers (tarefas 5 e 6)

A estrutura foi alterada para um único serviço `airflow-worker` (sem `container_name`), escalado com
`docker compose up -d --no-recreate --scale airflow-worker=5 airflow-worker`. Concorrência por worker = 2 (`AIRFLOW__CELERY__WORKER_CONCURRENCY`). Os demais serviços (bancos, Redis, scheduler, api-server, Flower) já estavam no ar desde a etapa 2 e não foram derrubados; o que foi levantado foi o serviço de workers, agora com 5 réplicas. (Para subir a pilha completa do zero já com 5 workers: `docker compose --profile dinamico --profile flower up -d --scale airflow-worker=5`.)

![docker compose ps airflow-worker: 5 containers](prints/4.1-terminal.png)
![Flower: 5 workers online](prints/4.2-flower-cinco-workers.png)

## 7. Etapa 5 – Reduzir para 2 workers sem derrubar os serviços (tarefa 7)

Com **2 runs em andamento** (`sleep_segundos=40`, 6 extrações ativas), executou-se `--scale airflow-worker=2`. O comando levou ~43 s para retornar: os workers removidos receberam SIGTERM e fizeram *warm shutdown*, terminando as tasks em curso antes de sair (`stop_grace_period: 120s`).

- Scheduler, api-server, triggerer, dag-processor, Flower, Redis e os dois Postgres mantiveram **o mesmo container ID**.
- As 6 extrações (iniciadas às 23:14:33) terminaram às 23:15:15–23:15:17 (~42 s, coerente com o sleep de 40 s): **8/8 tasks `success`, sem retry**.

![IDs dos serviços centrais antes e depois (idênticos)](prints/05.4-ids-antes-depois.png)
![docker compose ps airflow-worker: 2 containers](prints/5.3-terminal.png)
![Flower: 2 workers online](prints/5.1-flower-dois-workers.png)
![Graph da run reducao_231432_2 (success)](prints/5.2-airflow-pos-reducao.png)

## 8. Etapa 6 – Autoscaling automático, mín. 1 / máx. 5 (tarefa 8)

### 8.1 Abordagem

**Em que informação se baseia.** Na demanda do Airflow: o número de task instances em `queued` + `running` no **banco de metadados** (`SELECT count(*) FROM task_instance WHERE state IN ('queued','running')`). É a fonte de verdade do trabalho pendente e em execução; o tamanho da fila no Redis, por exemplo, não enxerga tasks já em execução.

**Cálculo.** `alvo = clamp(ceil(demanda / concurrency), 1, 5)`, com `concurrency = 2`. A cada 5 s o autoscaler registra `demanda=X, workers_atuais=Y, alvo=Z, ação=...`.

**Quando aumenta.** Imediatamente, no primeiro ciclo em que `alvo > workers_atuais`, via `docker compose up -d --no-deps --no-recreate --scale airflow-worker=<alvo> airflow-worker`.

**Quando diminui.** Somente após **60 s contínuos** com `alvo < workers_atuais` (cooldown contra oscilação entre rajadas). Aí remove **apenas workers ociosos** – confirmados por `celery inspect active` e `reserved` vazios dentro do container (se a inspeção falhar, o worker é mantido) – com `docker stop -t 120` + `docker rm`. O SIGTERM aciona o *warm shutdown* do Celery, que termina as tasks em andamento antes de sair; o SIGKILL só viria após o grace period de 120 s (maior que qualquer task). Nunca desce abaixo de 1.

**Alternativas consideradas**

| Alternativa | Decisão | Motivo |
|---|---|---|
| Celery `--autoscale=max,min` | Não | Escala **processos dentro de um worker**, não containers/workers; não aumenta capacidade de host nem tem o contexto do Airflow. Pode complementar. |
| **KEDA + Helm chart oficial do Airflow (Kubernetes)** | Não neste laboratório; é a solução de **produção** | Usa a mesma métrica (tasks `queued+running`) e `terminationGracePeriodSeconds` para o warm shutdown. Exige um cluster Kubernetes, fora do escopo do ambiente Docker Compose. |
| Docker Swarm | Não | `docker service scale` é manual; o Swarm não tem autoscaler nativo. |
| Autoscaling de nuvem (ECS Service Auto Scaling / ASG) | Não | Ótimo em produção, mas exige conta e infraestrutura de nuvem. |
| Escala por horário (cron 20h–23h) | Não | Previsível, porém cega: se o pico mudar de hora, falta ou sobra capacidade; não "acompanha a demanda". Útil como piso complementar. |
| **Script próprio + docker compose** | **Escolhida** | Reproduz a lógica do KEDA (métrica = tasks pendentes) em Docker Compose, de forma transparente e auditável. |

### 8.2 Execução do pico

O autoscaler foi iniciado com 2 workers e estabilizou em **1** (23:23:18, removendo um worker ocioso, warm shutdown em 3 s). Em seguida, o pico foi simulado três vezes, disparando as runs ao mesmo tempo pela API REST do Airflow:

| Rodada | Runs × sleep | Disparo | Subida | Descida | Tasks |
|---|---|---|---|---|---|
| 1 | 6 × 20 s | 23:23:49 | 23:23:53 – demanda 18, 1→5 | 23:25:38 – 5→1 | 24/24 `success` |
| **2** (prints) | **8 × 30 s** | 23:30:54 | 23:30:55 – demanda 24, 1→5 | 23:33:20 – 5→1 | 32/32 `success` |
| 3 | 6 × 20 s | 23:42:37 | 23:42:39 – demanda 18, 1→5 | 23:44:23 – 5→1 | 24/24 `success` |

Em todas as rodadas: mínimo 1 e máximo 5 respeitados, `try_number=1` em todas as tasks (nenhuma falha nem retry) e remoção apenas de workers ociosos, com warm shutdown de 3 a 4 s. Na rodada 2, o histórico de containers (`06c-historico.rodada2.log`) mostra 1 worker até 23:30:54, 5 workers de 23:30:59 a 23:33:18 e 1 worker depois.

```
23:23:18 demanda=0,  workers_atuais=2, alvo=1, acao=ESCALAR_ABAIXO 2->1
23:30:55 demanda=24, workers_atuais=1, alvo=5, acao=ESCALAR_ACIMA 1->5
23:33:20 demanda=0,  workers_atuais=5, alvo=1, acao=ESCALAR_ABAIXO 5->1 (removendo 4 ociosos)
23:33:23 4 workers encerrados (warm shutdown em 3 s) e removidos
```

Nas runs do pico, as 3 extrações de uma mesma run se escalonam (até ~50 s entre a primeira e a última) porque a capacidade é limitada pela escala corrente: é espera na fila, e é justamente o que o autoscaler resolve ao subir workers. O paralelismo puro das 3 extrações está demonstrado na Etapa 2.

![Flower no pico: 5 workers online e 10 tasks ativas](prints/6.1-flower-inicio.png)
![Airflow no pico: 8 runs em execução (8 de 10 ativas)](prints/6.1-airflow-inicio.png)
![Flower depois do pico: 1 worker online](prints/06.5-flower-depois-1.png)
![Flower logo após a descida: 1 online e os 4 workers removidos como offline](prints/6.2-flower-final.png)
![Lista de runs pico_*: todas em Sucesso](prints/6.2-airflow-final.png)
![Graph da run pico_233054_1: sem tasks com falha](prints/06.3-airflow-graph-pico.png)
![Log do autoscaler: subida e descida](prints/06.4-log-autoscaler.png)

### 8.3 Descida com tasks em execução (prova de "sem perda de trabalho")

Teste adicional (`scripts/08-descida-com-tasks-em-execucao.sh`): 6 runs curtas (20 s) **mais 1 run longa (200 s)**, disparadas juntas. Após o pico curto, a demanda caiu para as 3 tasks longas (ainda em execução) e o autoscaler passou a reduzir a capacidade **sem tocar nos workers ocupados**:

```
00:07:44 demanda=21, workers_atuais=1, alvo=5, acao=ESCALAR_ACIMA 1->5
00:09:46 demanda=3,  workers_atuais=5, alvo=2, acao=ESCALAR_ABAIXO 5->3 (removendo os 2 ociosos)
00:10:49 demanda=3,  workers_atuais=3, alvo=2, acao=aguardando_workers_ociosos   <- 3 workers ocupados: não remove
00:11:05 demanda=3,  workers_atuais=3, alvo=2, acao=ESCALAR_ABAIXO 3->2 (o worker que acabou de ficar ocioso)
00:12:08 demanda=0,  workers_atuais=2, alvo=1, acao=ESCALAR_ABAIXO 2->1
```

Os 3 workers restantes tinham 1 task ativa cada (print do Flower). As tasks longas executaram de 00:07:40/00:07:53 até 00:11:01–00:11:15 (≈200 s completos) e terminaram em `success`, `try_number=1`; no total, as 28 tasks do teste terminaram em `success` sem retry. A capacidade caiu 5→3→2→1 conforme os workers ficavam ociosos: o ajuste não causou perda de trabalho.

![Flower durante a descida: 3 workers online, cada um com 1 task longa ativa](prints/06.6-flower-descida-tasks-ativas.png)
![Log do autoscaler: remove só os ociosos e aguarda quando todos estão ocupados](prints/06.7-log-descida-com-tasks.png)
![Graph da run longa_000739_1 (200 s): todas as tasks success](prints/06.8-graph-run-longa.png)
