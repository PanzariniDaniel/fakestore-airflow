#!/usr/bin/env bash
# Etapa 6a: sobe o autoscaler (build + container proprio com docker.sock).
source "$(dirname "$0")/lib.sh"; iniciar_log 06a-subir-autoscaler
titulo "build + up do autoscaler"
dc --profile autoscaler up -d --build autoscaler
sleep 10
dc --profile '*' ps
titulo "ultimas linhas do log do autoscaler"
docker logs --tail 15 "$(dc --profile '*' ps -q autoscaler)"
