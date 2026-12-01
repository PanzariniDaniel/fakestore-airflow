#!/usr/bin/env bash
# Etapa 4: servico unico escalavel, 5 workers.
source "$(dirname "$0")/lib.sh"; iniciar_log 04-subir-dinamico-5
titulo "airflow-worker (sem container_name) com --scale 5"
dc up -d --no-recreate --scale airflow-worker=5 airflow-worker
sleep 15
titulo "docker compose ps"; dc ps airflow-worker
titulo "reiniciando o Flower (limpa workers offline antigos do painel)"; dc restart flower >/dev/null; esperar_healthy flower; sleep 10
titulo "workers no Flower"
curl -s -u "$FLOWER_USER:$FLOWER_PASSWORD" "$FLOWER_URL/api/workers?refresh=1" | python3 -c "import sys,json;d=json.load(sys.stdin);print(len(d),'workers:',sorted(d))"
