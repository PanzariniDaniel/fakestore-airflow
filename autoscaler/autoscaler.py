#!/usr/bin/env python3
"""Autoscaler de workers Celery (Airflow) - min 1, max 5.

Demanda  = tasks em 'queued' + 'running' no banco de metadados do Airflow.
Alvo     = ceil(demanda / concurrency), limitado a [MIN, MAX].
Sobe     = imediatamente quando alvo > workers atuais.
Desce    = so apos SCALE_DOWN_COOLDOWN s ininterruptos com alvo < atuais, e SOMENTE
           removendo workers OCIOSOS (celery inspect: sem active/reserved).
           A remocao e `docker stop` com grace period => warm shutdown (SIGTERM):
           o Celery termina as tasks em andamento antes de sair.
"""
import json
import math
import os
import subprocess
import sys
import threading
import time
from datetime import datetime

import psycopg2

PROJECT = os.environ.get("COMPOSE_PROJECT_NAME", "fakestore-airflow")
SERVICE = os.environ.get("WORKER_SERVICE", "airflow-worker")
DSN = os.environ["METADATA_DSN"]
CONC = int(os.environ.get("WORKER_CONCURRENCY", "2"))
MIN_W = int(os.environ.get("MIN_WORKERS", "1"))
MAX_W = int(os.environ.get("MAX_WORKERS", "5"))
POLL = int(os.environ.get("POLL_SECONDS", "5"))
COOLDOWN = int(os.environ.get("SCALE_DOWN_COOLDOWN", "60"))
GRACE = int(os.environ.get("WORKER_GRACE_SECONDS", "120"))
HOST_DIR = os.environ["HOST_PROJECT_DIR"]

draining: set[str] = set()  # containers em warm shutdown (nao contam como capacidade)
lock = threading.Lock()


def log(msg: str) -> None:
    print(f"{datetime.now().astimezone().strftime('%Y-%m-%d %H:%M:%S%z')} {msg}", flush=True)


def sh(args: list[str], check: bool = True) -> str:
    r = subprocess.run(args, capture_output=True, text=True, cwd=HOST_DIR)
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} -> {r.stderr.strip()}")
    return r.stdout.strip()


def demanda() -> int:
    with psycopg2.connect(DSN, connect_timeout=5) as c, c.cursor() as cur:
        cur.execute("SELECT count(*) FROM task_instance WHERE state IN ('queued','running')")
        return cur.fetchone()[0]


def containers() -> list[tuple[str, str]]:
    """(id curto, nome) dos containers do servico, exceto os em drenagem."""
    out = sh(["docker", "ps", "--filter", f"label=com.docker.compose.project={PROJECT}",
              "--filter", f"label=com.docker.compose.service={SERVICE}",
              "--format", "{{.ID}} {{.Names}}"])
    res = [tuple(l.split(" ", 1)) for l in out.splitlines() if l.strip()]
    with lock:
        return [(i, n) for i, n in res if i not in draining]


APP = "airflow.providers.celery.executors.celery_executor.app"


def _inspect(cid: str, cmd: str) -> list:
    out = sh(["docker", "exec", cid, "celery", "--app", APP, "inspect", cmd, "--json",
              "-d", f"celery@{cid}"])
    data = json.loads(out[out.index("{"):])
    return data.get(f"celery@{cid}", [])


def ociosos(ids: list[str]) -> list[str]:
    """IDs de containers sem task ativa nem reservada (celery inspect dentro do container).
    Erro/ausencia de resposta => NAO considera ocioso (decisao conservadora)."""
    livres = []
    for cid in ids:
        try:
            if not _inspect(cid, "active") and not _inspect(cid, "reserved"):
                livres.append(cid)
        except Exception as e:
            log(f"inspect falhou em {cid}: {e} (worker mantido)")
    return livres


def scale_up(alvo: int) -> None:
    sh(["docker", "compose", "-p", PROJECT, "up", "-d", "--no-deps", "--no-recreate",
        "--scale", f"{SERVICE}={alvo}", SERVICE])


def drain(cid: str) -> None:
    """Warm shutdown: docker stop envia SIGTERM e espera ate GRACE s antes do SIGKILL."""
    with lock:
        draining.add(cid)

    def run():
        t0 = time.time()
        sh(["docker", "stop", "-t", str(GRACE), cid], check=False)
        sh(["docker", "rm", cid], check=False)
        with lock:
            draining.discard(cid)
        log(f"worker {cid} encerrado (warm shutdown em {time.time() - t0:.0f}s) e removido")

    threading.Thread(target=run, daemon=True).start()


def main() -> None:
    log(f"autoscaler iniciado: min={MIN_W} max={MAX_W} concurrency={CONC} poll={POLL}s "
        f"cooldown={COOLDOWN}s grace={GRACE}s")
    baixa_desde = None
    while True:
        try:
            dem = demanda()
            cont = containers()
            atuais = len(cont)
            alvo = max(MIN_W, min(MAX_W, math.ceil(dem / CONC)))
            acao = "manter"

            if atuais < MIN_W:
                alvo = max(alvo, MIN_W)
            if alvo > atuais:
                baixa_desde = None
                acao = f"ESCALAR_ACIMA {atuais}->{alvo}"
                log(f"demanda={dem}, workers_atuais={atuais}, alvo={alvo}, acao={acao}")
                scale_up(alvo)
                time.sleep(POLL)
                continue
            if alvo < atuais:
                if baixa_desde is None:
                    baixa_desde = time.time()
                espera = time.time() - baixa_desde
                if espera >= COOLDOWN:
                    livres = ociosos([i for i, _ in cont])
                    n = min(atuais - alvo, len(livres), atuais - MIN_W)
                    if n > 0:
                        acao = f"ESCALAR_ABAIXO {atuais}->{atuais - n} (removendo ociosos {livres[:n]})"
                        log(f"demanda={dem}, workers_atuais={atuais}, alvo={alvo}, acao={acao}")
                        for cid in livres[:n]:
                            drain(cid)
                        baixa_desde = time.time()  # novo cooldown para o proximo degrau
                        time.sleep(POLL)
                        continue
                    acao = "aguardando_workers_ociosos"
                else:
                    acao = f"cooldown {espera:.0f}/{COOLDOWN}s"
            else:
                baixa_desde = None
            log(f"demanda={dem}, workers_atuais={atuais}, alvo={alvo}, acao={acao}")
        except Exception as e:  # nunca derruba o loop
            log(f"ERRO: {e}")
        time.sleep(POLL)


if __name__ == "__main__":
    sys.exit(main())
