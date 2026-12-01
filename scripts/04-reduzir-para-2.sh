#!/usr/bin/env bash
# Etapa 5: reduzir 5 -> 2 SEM derrubar os demais servicos, com uma DAG rodando.
source "$(dirname "$0")/lib.sh"; iniciar_log 05-reduzir-para-2
snap() { docker ps --format '{{.Names}} {{.ID}} {{.CreatedAt}} {{.Status}}' | grep -E 'scheduler|apiserver|flower|redis|postgres|triggerer|dag-processor' | sort; }
titulo "ANTES: id/uptime dos servicos centrais"; snap > /tmp/snap_antes.txt; cat /tmp/snap_antes.txt
titulo "disparando 2 runs (sleep 40s) para ter tasks em execucao durante a reducao"
disparar_runs 2 40 reducao
sleep 15
titulo "reduzindo: --scale airflow-worker=2 (sem recriar os demais)"
dc up -d --no-recreate --scale airflow-worker=2 airflow-worker
dc ps airflow-worker
titulo "aguardando as runs terminarem (workers removidos fazem warm shutdown)"
aguardar_runs_finalizarem 300
titulo "DEPOIS: mesmos IDs/uptime dos servicos centrais"; snap
echo "--- diff (vazio = nada recriado):"; diff <(awk '{print $1,$2}' /tmp/snap_antes.txt) <(snap | awk '{print $1,$2}') && echo "IDs identicos: scheduler/api/flower/etc. NAO foram derrubados"
titulo "workers no Flower"
curl -s -u "$FLOWER_USER:$FLOWER_PASSWORD" "$FLOWER_URL/api/workers?refresh=1" | python3 -c "import sys,json;d=json.load(sys.stdin);print(len(d),'workers:',sorted(d))"
titulo "estado das tasks das runs 'reducao' (nenhuma deve estar failed)"
tabela_tasks "AND ti.run_id LIKE 'reducao%'"
pg_airflow -c "SELECT ti.state, count(*) FROM task_instance ti WHERE ti.dag_id='$DAG_ID' AND ti.run_id LIKE 'reducao%' GROUP BY 1;"
