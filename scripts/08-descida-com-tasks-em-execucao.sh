#!/usr/bin/env bash
# Prova de "sem perda de trabalho" no autoscaler: 6 runs curtas (20 s) + 1 run LONGA (200 s).
# Depois do pico curto, a demanda cai para as 3 tasks longas; o autoscaler reduz workers enquanto elas
# AINDA executam (removendo so os ociosos) e as tasks longas devem terminar em success.
source "$(dirname "$0")/lib.sh"; iniciar_log 08-descida-com-tasks-em-execucao
titulo "baseline"; docker ps --filter label=com.docker.compose.service=airflow-worker --format '{{.Names}}'
T0=$(date +%s)
titulo "disparando 6 runs curtas (20 s) + 1 run longa (200 s)"
disparar_runs 6 20 misto; disparar_runs 1 200 longa
titulo "monitorando: [hora] workers | tasks running | tasks queued"
while true; do
  w=$(docker ps -q --filter label=com.docker.compose.service=airflow-worker | wc -l | tr -d ' ')
  rq=$(pg_airflow -t -A -c "SELECT count(*) FILTER (WHERE state='running'), count(*) FILTER (WHERE state='queued') FROM task_instance WHERE state IN ('running','queued')" | tr '|' ' ')
  echo "[$(date +%H:%M:%S)] t+$(( $(date +%s) - T0 ))s workers=$w running/queued=$rq"
  n=$(curl -s "$AIRFLOW_URL/api/v2/dags/$DAG_ID/dagRuns?state=queued&state=running&limit=100" -H "Authorization: Bearer $(token)" | python3 -c "import sys,json;print(json.load(sys.stdin)['total_entries'])")
  [ "$n" = "0" ] && [ "$w" -le 1 ] && break
  [ $(( $(date +%s) - T0 )) -gt 600 ] && { echo "TIMEOUT"; break; }
  sleep 10
done
titulo "decisoes do autoscaler no periodo (sem 'manter'/'cooldown')"
docker logs --since "$(date -r $T0 +%Y-%m-%dT%H:%M:%S)" "$(dc --profile '*' ps -q autoscaler)" 2>&1 | grep -vE "acao=manter|acao=cooldown"
titulo "estado final das tasks das runs misto_* e longa_*"
pg_airflow -c "SELECT state, count(*), max(try_number) AS max_try FROM task_instance WHERE dag_id='$DAG_ID' AND (run_id LIKE 'misto%' OR run_id LIKE 'longa%') GROUP BY 1;"
pg_airflow -c "SELECT ti.run_id, ti.task_id, ti.state, ti.try_number, to_char(ti.start_date AT TIME ZONE 'America/Sao_Paulo','HH24:MI:SS') ini, to_char(ti.end_date AT TIME ZONE 'America/Sao_Paulo','HH24:MI:SS') fim FROM task_instance ti WHERE ti.run_id LIKE 'longa%' ORDER BY ti.task_id;"
