#!/usr/bin/env bash
# Etapa 2: Airflow com 3 workers FIXOS, subindo servicos separadamente.
source "$(dirname "$0")/lib.sh"; iniciar_log 02-subir-fixo

titulo "1/6 airflow-init (migra DB, cria usuario admin)"
dc up airflow-init 2>&1 | tail -n 25
titulo "2/6 bancos e redis (postgres, postgres-dados, redis)"
dc up -d postgres postgres-dados redis
esperar_healthy postgres; esperar_healthy postgres-dados; esperar_healthy redis
dc ps
titulo "3/6 scheduler, dag-processor, triggerer e api-server"
dc up -d airflow-scheduler airflow-dag-processor airflow-triggerer airflow-apiserver
esperar_healthy airflow-apiserver; esperar_healthy airflow-scheduler
dc ps
titulo "4/6 workers FIXOS (container_name airflow-worker-1/2/3)"
dc up -d airflow-worker-1 airflow-worker-2 airflow-worker-3
for w in airflow-worker-1 airflow-worker-2 airflow-worker-3; do esperar_healthy "$w"; done
dc --profile '*' ps
titulo "5/6 flower"
dc up -d flower; esperar_healthy flower
echo "Workers no Flower:"; curl -s -u "$FLOWER_USER:$FLOWER_PASSWORD" "$FLOWER_URL/api/workers?refresh=1" | python3 -c "import sys,json;print(sorted(json.load(sys.stdin)))"

titulo "6/6 executar a DAG uma vez"
aguardar_dag_registrada; despausar_dag
disparar_runs 1 20 etapa2
sleep 5; aguardar_runs_finalizarem 300
titulo "task instances (start/end => prova de paralelismo)"
tabela_tasks
titulo "dados gravados no Postgres de dados"
contagens_dados
