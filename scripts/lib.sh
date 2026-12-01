#!/usr/bin/env bash
# Funcoes comuns aos scripts. Uso: source "$(dirname "$0")/lib.sh"; iniciar_log NN-nome
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mkdir -p evidencias

# Garante .env e HOST_PROJECT_DIR correto (necessario ao autoscaler, caminho absoluto)
[ -f .env ] || { echo "Falta .env (cp .env.example .env)"; exit 1; }
if grep -q '^HOST_PROJECT_DIR=' .env; then
  sed -i.bak "s|^HOST_PROJECT_DIR=.*|HOST_PROJECT_DIR=\"$ROOT\"|" .env && rm -f .env.bak
else
  echo "HOST_PROJECT_DIR=\"$ROOT\"" >> .env
fi
set -a; source .env; set +a

AIRFLOW_URL="http://localhost:8080"
FLOWER_URL="http://localhost:5555"
DAG_ID="fakestore_pipeline"

iniciar_log() {  # grava tudo (stdout+stderr) em evidencias/<nome>.log
  exec > >(tee -a "evidencias/$1.log") 2>&1
  echo "===== $(date '+%Y-%m-%d %H:%M:%S%z') | $1 | $0 ====="
}
titulo() { echo; echo "----- [$(date '+%H:%M:%S')] $* -----"; }
dc() { docker compose "$@"; }

esperar_healthy() {  # esperar_healthy <servico> [timeout_s]
  local svc="$1" t="${2:-300}" i=0 cid st
  while [ $i -lt $t ]; do
    cid=$(docker compose --profile '*' ps -q "$svc" | head -1)
    st=$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null || echo "?")
    [ "$st" = "healthy" ] && { echo "$svc healthy"; return 0; }
    sleep 3; i=$((i+3))
  done
  echo "TIMEOUT esperando $svc"; return 1
}

token() {
  curl -s -X POST "$AIRFLOW_URL/auth/token" -H 'Content-Type: application/json' \
    -d "{\"username\":\"${_AIRFLOW_WWW_USER_USERNAME}\",\"password\":\"${_AIRFLOW_WWW_USER_PASSWORD}\"}" \
    | python3 -c "import sys,json;print(json.load(sys.stdin)['access_token'])"
}

despausar_dag() {
  local T; T=$(token)
  curl -s -X PATCH "$AIRFLOW_URL/api/v2/dags/$DAG_ID" -H "Authorization: Bearer $T" \
    -H 'Content-Type: application/json' -d '{"is_paused": false}' | python3 -c "import sys,json;d=json.load(sys.stdin);print('dag',d['dag_id'],'is_paused=',d['is_paused'])"
}

aguardar_dag_registrada() {
  local T i=0; T=$(token)
  until curl -sf "$AIRFLOW_URL/api/v2/dags/$DAG_ID" -H "Authorization: Bearer $T" >/dev/null; do
    sleep 3; i=$((i+3)); [ $i -gt 180 ] && { echo "DAG nao apareceu"; return 1; }
  done
  echo "DAG $DAG_ID registrada"
}

# dispara N runs ao mesmo tempo (REST) com o sleep indicado; imprime os run_ids
disparar_runs() {  # disparar_runs <n> <sleep_segundos> <prefixo>
  local n="$1" s="$2" p="$3" T pids=(); T=$(token)
  for i in $(seq 1 "$n"); do
    ( curl -s -X POST "$AIRFLOW_URL/api/v2/dags/$DAG_ID/dagRuns" \
        -H "Authorization: Bearer $T" -H 'Content-Type: application/json' \
        -d "{\"dag_run_id\":\"${p}_$(date +%H%M%S)_$i\",\"logical_date\":null,\"conf\":{\"sleep_segundos\":$s}}" \
      | python3 -c "import sys,json;d=json.load(sys.stdin);print('disparada:',d.get('dag_run_id',d))" ) &
    pids+=($!)
  done
  wait "${pids[@]}"  # so as requisicoes (nao o monitor em background)
}

# espera nao haver runs queued/running
aguardar_runs_finalizarem() {  # [timeout_s]
  local t="${1:-600}" i=0 T n
  while [ $i -lt "$t" ]; do
    T=$(token)
    n=$(curl -s "$AIRFLOW_URL/api/v2/dags/$DAG_ID/dagRuns?state=queued&state=running&limit=100" -H "Authorization: Bearer $T" | python3 -c "import sys,json;print(json.load(sys.stdin)['total_entries'])")
    [ "$n" = "0" ] && { echo "todas as runs finalizadas"; return 0; }
    sleep 5; i=$((i+5))
  done
  echo "TIMEOUT aguardando runs"; return 1
}

pg_airflow() { docker compose exec -T postgres psql -U "$AIRFLOW_DB_USER" -d "$AIRFLOW_DB_NAME" "$@"; }
pg_dados()   { docker compose exec -T postgres-dados psql -U "$DADOS_DB_USER" -d "$DADOS_DB_NAME" "$@"; }

contagens_dados() {
  pg_dados -c "SELECT 'bronze.users_raw' AS tabela, count(*) FROM bronze.users_raw
               UNION ALL SELECT 'bronze.products_raw', count(*) FROM bronze.products_raw
               UNION ALL SELECT 'bronze.carts_raw', count(*) FROM bronze.carts_raw
               UNION ALL SELECT 'silver.resumo_carga', count(*) FROM silver.resumo_carga;"
}

# start/end das task instances por run -> prova de paralelismo
tabela_tasks() {  # [filtro SQL extra]
  pg_airflow -c "SELECT ti.run_id, ti.task_id, ti.state, ti.hostname,
        to_char(ti.start_date AT TIME ZONE 'America/Sao_Paulo','HH24:MI:SS') AS inicio,
        to_char(ti.end_date   AT TIME ZONE 'America/Sao_Paulo','HH24:MI:SS') AS fim
     FROM task_instance ti
     WHERE ti.dag_id='$DAG_ID' ${1:-} ORDER BY ti.run_id, ti.start_date;"
}
