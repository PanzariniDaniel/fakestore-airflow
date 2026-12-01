#!/usr/bin/env bash
# Etapa 6b: dispara >=5 runs simultaneas e acompanha a escala. Uso: 06-simular-pico.sh [N_RUNS=6] [SLEEP=20]
source "$(dirname "$0")/lib.sh"; iniciar_log 06b-simular-pico
N="${1:-6}"; S="${2:-20}"
HIST="evidencias/06c-historico-compose-ps.log"; : > "$HIST"
touch /tmp/pico_ativo
( while [ -f /tmp/pico_ativo ]; do
    echo "== $(date '+%H:%M:%S') | workers=$(docker ps -q --filter label=com.docker.compose.service=airflow-worker | wc -l | tr -d ' ')" >> "$HIST"
    docker compose ps airflow-worker --format 'table {{.Name}}\t{{.Status}}' >> "$HIST" 2>&1; sleep 5
  done ) &
titulo "baseline: workers antes do pico"; docker ps --filter label=com.docker.compose.service=airflow-worker --format '{{.Names}} {{.Status}}'
titulo "disparando $N runs simultaneas (sleep=${S}s)"
T0=$(date +%s); disparar_runs "$N" "$S" pico
echo "log do autoscaler durante o pico:"
( docker logs -f --since 5s "$(dc --profile '*' ps -q autoscaler)" 2>&1 | grep --line-buffered -v 'acao=manter' & echo $! > /tmp/logpid ); 
aguardar_runs_finalizarem 600
titulo "runs finalizadas em $(( $(date +%s) - T0 ))s; aguardando reducao (cooldown + warm shutdown)"
for i in $(seq 1 30); do
  n=$(docker ps -q --filter label=com.docker.compose.service=airflow-worker | wc -l | tr -d ' ')
  echo "[$(date +%H:%M:%S)] workers=$n"; [ "$n" -le "${MIN_WORKERS:-1}" ] && break; sleep 10
done
kill "$(cat /tmp/logpid)" 2>/dev/null || true; rm -f /tmp/pico_ativo
titulo "resultado: estado das tasks das runs do pico"
pg_airflow -c "SELECT ti.state, count(*) FROM task_instance ti WHERE ti.dag_id='$DAG_ID' AND ti.run_id LIKE 'pico%' GROUP BY 1;"
pg_airflow -c "SELECT state, count(*) FROM dag_run WHERE dag_id='$DAG_ID' AND run_id LIKE 'pico%' GROUP BY 1;"
