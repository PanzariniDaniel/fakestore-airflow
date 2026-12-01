# Anexo A – Matriz de conformidade com o enunciado

Legenda: ✅ atendido e comprovado · ⚠️ atendido com ressalva. Nenhum item ficou sem atendimento. Referências `arquivo:linha` apontam para o código entregue; logs em `evidencias/`.

## Tarefas

| # | Requisito | Status | Evidência |
|---|---|---|---|
| 1 | Capturar Users, Products e Carts da API | ✅ | `dags/fakestore_pipeline.py:32` (`requests.get`, timeout 30); 10/20/7 registros por run (`02-subir-fixo.log`) |
| 2 | Paralelizar a captura | ✅ | Run `etapa2_224458_1`: 3 extrações iniciam às 22:44:59 (Graph e Gantt, seção 4). ⚠️ No pico, as 3 extrações de uma run se escalonam porque a capacidade é limitada: é espera em fila, não falta de paralelismo no grafo |
| 3 | CeleryExecutor com 3 workers fixos | ✅ | `docker-compose.yaml:207-217`; Flower com 3 workers (`prints/02.3`) |
| 4 | Interromper e destruir os containers dos workers | ✅ | `03-destruir-workers.log`: `docker ps -a \| grep worker` vazio |
| 5 | Workers criados de forma dinâmica | ✅ | serviço `airflow-worker` sem `container_name` (`docker-compose.yaml:221`) |
| 6 | Subir com 5 workers | ✅ | `04-subir-dinamico-5.log`; Flower com 5 online (`prints/4.2`) |
| 7 | Reduzir para 2 sem derrubar os serviços | ✅ | `05-reduzir-para-2.log`: IDs idênticos dos serviços centrais; reduzido com 6 extrações em execução, 8/8 `success` |
| 8a | Escala automática, mín. 1 e máx. 5 | ✅ | `06d-autoscaler.log`: `workers_atuais` e `alvo` sempre entre 1 e 5 |
| 8b | Sem perda de trabalho | ✅ | `stop_grace_period: 120s` (`docker-compose.yaml:65`); remoção só de workers ociosos (`autoscaler.py:75`); teste com tasks de 200 s em execução durante a descida: o autoscaler aguardou (`aguardando_workers_ociosos`) e só removeu workers ociosos, 28/28 tasks `success`, `try_number=1` (`08-descida-com-tasks-em-execucao.log`); 80 tasks das 3 rodadas de pico em `success` |
| 8c | Pico com ≥5 runs simultâneas, ~20 s por task | ✅ | 6 × 20 s (rodadas 1 e 3) e 8 × 30 s (rodada 2), disparadas ao mesmo tempo por REST (`06b-simular-pico.rodadaN.log`) |
| 8d | Descrição da abordagem (base, subida, descida, alternativas) | ✅ | Relatório, seção 8.1 (e `README.md`) |

## Requisitos obrigatórios

| Requisito | Status | Evidência |
|---|---|---|
| Fonte: FakeStore API | ✅ | `fakestore_pipeline.py:21` |
| TaskFlow (`@dag`/`@task`); dependências pela chamada das funções | ✅ | `fakestore_pipeline.py:64` e `:120`; nenhuma ocorrência de `>>` |
| XComs automáticos via `return`, dados pequenos | ✅ | maior XCom = **63 bytes** (tabela `xcom_v2`, `07-coletar-evidencias.log`) |
| `pendulum`, `America/Sao_Paulo`, `start_date`, `catchup=False` | ✅ | `fakestore_pipeline.py:67-68` |
| `max_active_runs` ≥ 5 | ✅ | `max_active_runs=10` |
| Dados gravados no Postgres de dados | ✅ | 320 / 640 / 224 linhas bronze e 32 em `silver.resumo_carga` (`07-…log`) |
| Postgres separado; conexão via `AIRFLOW_CONN_…` | ✅ | `docker-compose.yaml:33` |
| Imagens com versão fixada; `.env`, `.env.example`, `.gitignore` | ✅ | `.env.example`, `docker-compose.yaml`, `.gitignore` |
| Scripts 01–07 gravando em `evidencias/` | ✅ | `scripts/` |
| Autoscaler: log de decisões, subida imediata, descida com cooldown só de ociosos | ✅ | `autoscaler.py:49,75,118,134`; `06d-autoscaler.log` |
| Risco do `docker.sock` documentado | ✅ | Relatório 8.1 e `README.md` |
| Nenhuma task com falha | ✅ | 128 `success`, 0 de outros estados; 32 dag runs `success` (`07-…log`) |

## Entrega

| Item | Status | Onde |
|---|---|---|
| Carregamento dos serviços separados | ✅ | seção 4 |
| UI do Airflow com o Graph de execução | ✅ | seções 4, 7 e 8 |
| UI do Flower com os workers ativos | ✅ | 3, 5, 2 workers e pico (5) / depois (1) |
| Escala automática: capacidade subindo e descendo + Graph sem falhas | ✅ | seção 8.2 |
| Relatório em PDF com as evidências de cada etapa (prints de UIs e saídas de terminal) | ✅ | este documento |
