#!/usr/bin/env bash
# Coleta final: log do autoscaler, ps, validacoes de XCom, paralelismo, dados e falhas.
source "$(dirname "$0")/lib.sh"; iniciar_log 07-coletar-evidencias
titulo "docker compose ps"; dc --profile '*' ps
titulo "log completo do autoscaler -> evidencias/06d-autoscaler.log"
docker logs "$(dc --profile '*' ps -q autoscaler)" > evidencias/06d-autoscaler.log 2>&1 || true
grep -v 'acao=manter' evidencias/06d-autoscaler.log | tail -n 60
titulo "limites 1-5 (max workers_atuais/alvo no log)"
grep -oE 'workers_atuais=[0-9]+' evidencias/06d-autoscaler.log | cut -d= -f2 | sort -n | sed -n '1p;$p' | tr '\n' ' '; echo "(min max)"
grep -oE 'alvo=[0-9]+' evidencias/06d-autoscaler.log | cut -d= -f2 | sort -n | sed -n '1p;$p' | tr '\n' ' '; echo "(min max alvo)"
titulo "tamanho real dos XComs (bytes) no banco de metadados"
pg_airflow -c "SELECT ti.task_id, x.key, length(x.value::text) AS bytes, x.value::text FROM xcom_v2 x JOIN task_instance ti ON ti.id=x.task_instance_id WHERE ti.dag_id='$DAG_ID' ORDER BY x.timestamp DESC LIMIT 8;"
pg_airflow -c "SELECT max(length(x.value::text)) AS maior_xcom_bytes FROM xcom_v2 x JOIN task_instance ti ON ti.id=x.task_instance_id WHERE ti.dag_id='$DAG_ID';"
titulo "estado de TODAS as task instances da DAG"
pg_airflow -c "SELECT state, count(*) FROM task_instance WHERE dag_id='$DAG_ID' GROUP BY 1 ORDER BY 1;"
titulo "estado de TODAS as dag runs"
pg_airflow -c "SELECT state, count(*) FROM dag_run WHERE dag_id='$DAG_ID' GROUP BY 1;"
titulo "paralelismo das 3 extracoes (uma run do pico)"
tabela_tasks "AND ti.run_id = (SELECT run_id FROM dag_run WHERE run_id LIKE 'pico%' ORDER BY run_id LIMIT 1)"
titulo "dados no Postgres de dados"; contagens_dados
pg_dados -c "SELECT run_id, carga_ts, users, products, carts FROM silver.resumo_carga ORDER BY carga_ts DESC LIMIT 10;"
