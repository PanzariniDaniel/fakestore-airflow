#!/usr/bin/env bash
# Etapa 3: interromper e destruir os workers fixos.
source "$(dirname "$0")/lib.sh"; iniciar_log 03-destruir-workers
titulo "antes"; docker ps --format 'table {{.Names}}\t{{.Status}}'
titulo "stop + rm dos workers fixos"
dc stop airflow-worker-1 airflow-worker-2 airflow-worker-3
dc rm -f airflow-worker-1 airflow-worker-2 airflow-worker-3
titulo "depois (docker ps -a | grep worker deve ser vazio)"
docker ps --format 'table {{.Names}}\t{{.Status}}'
echo "--- docker ps -a | grep worker:"; docker ps -a | grep -i worker || echo "(nenhum container de worker existe)"
