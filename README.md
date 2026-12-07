# Distributed Job Scheduler

Agendador distribuído de tarefas em **Java 21**, **Spring Boot 3.4** e **PostgreSQL 16**, projetado para execução confiável em múltiplos nós com concorrência sem duplicação (`FOR UPDATE SKIP LOCKED`), leases com heartbeat, retentativas com backoff exponencial e jitter, fila de mortos (Dead-Letter Queue) com reprocessamento, idempotência e observabilidade via Prometheus.

## Arquitetura

```text
                       ┌─────────────────────────┐
                       │   Clientes / REST API   │
                       │  /api/v1/jobs, /dlq...  │
                       └───────────┬─────────────┘
                                   │
                 ┌─────────────────┴─────────────────┐
                 ▼                                   ▼
     ┌───────────────────────┐           ┌───────────────────────┐
     │   scheduler-node-1    │           │   scheduler-node-2    │
     │  - Cron Planner       │           │  - Cron Planner       │
     │  - Worker Pool + Lease│           │  - Worker Pool + Lease│
     │  - Heartbeat & Reclaim│           │  - Heartbeat & Reclaim│
     │  - /actuator/prometheus│          │  - /actuator/prometheus│
     └───────────┬───────────┘           └───────────┬───────────┘
                 └─────────────────┬─────────────────┘
                                   ▼
                     ┌───────────────────────────┐
                     │       PostgreSQL 16       │
                     │  - job_definitions        │
                     │  - job_executions (LOCK)  │
                     │  - dead_letter_jobs       │
                     │  - worker_nodes           │
                     └───────────────────────────┘
```

### Garantias implementadas

- **Agendamento Cron com Timezone**: expressões cron de 6 campos (`segundos minutos horas dia mês dia-da-semana`) e timezone IANA configurável. O planner usa `FOR UPDATE SKIP LOCKED` e gera `idempotency_key` determinística (`cron:<jobId>:<epochSecond>`), evitando execuções duplicadas entre nós.
- **Workers distribuídos com Lease, Fencing Token e Heartbeat automático**: o claim em lote usa `SELECT ... FOR UPDATE SKIP LOCKED` no PostgreSQL, gera um `lease_token` (UUID) por tentativa e grava `locked_by` + `lease_expires_at`. Toda transição de estado (`RUNNING`, `SUCCEEDED`, `RETRY_SCHEDULED`, `DEAD_LETTERED`, `CANCELLED` e renovação de heartbeat) é feita por `UPDATE` atômico com fencing por `(id, locked_by, lease_token, attempt_count)`, impedindo que tentativas antigas ou corridas sobrescrevam cancelamentos ou novos claims. O runner renova o lease automaticamente em background e interrompe o handler caso o lease seja perdido.
- **Recuperação de falhas de nó (Lease Reclaim)**: um ciclo periódico detecta execuções `LEASED`/`RUNNING` cujo `lease_expires_at` expirou e aplica a política de retentativa ou envio para DLQ.
- **Retentativas com Backoff Exponencial + Jitter**: delay calculado por `min(initialBackoffMs * multiplier^(attempt - 1), maxBackoffMs)` com jitter de ±15% para evitar thundering herd.
- **Dead-Letter Queue (DLQ)**: execuções que esgotam `maxRetries` são movidas para `DEAD_LETTERED` e registradas em `dead_letter_jobs`, com suporte a reprocessamento via `POST /api/v1/dlq/{id}/requeue`.
- **Idempotência por job e segura sob concorrência**: disparos manuais em `POST /api/v1/jobs/{id}/trigger` usam índice único `(job_id, idempotency_key)` com `INSERT ... ON CONFLICT DO NOTHING` (prefixos `cron:` e `dlq-requeue:` reservados para uso interno).
- **Segurança local**: todas as rotas mutáveis (`POST`, `PUT`, `PATCH`, `DELETE`) em `/api/**` exigem o cabeçalho `X-API-Key` (variável `SCHEDULER_API_KEY`, padrão de desenvolvimento `dev-local-api-key-change-me`). No `docker-compose.yml`, todas as portas são publicadas apenas em `127.0.0.1` e `/actuator/health` usa `show-details: never`. Container runtime executa como usuário não-root (`appuser`).
- **Métricas Prometheus**: `scheduler_jobs_claimed_total`, `scheduler_jobs_succeeded_total`, `scheduler_jobs_retried_total`, `scheduler_jobs_dead_lettered_total`, `scheduler_leases_reclaimed_total`, `scheduler_heartbeats_total` e `scheduler_execution_duration_seconds`.

## Como rodar com Docker Compose

O `docker-compose.yml` sobe PostgreSQL 16, **dois nós concorrentes** (`scheduler-node-1` na porta `8080` e `scheduler-node-2` na porta `8081`) e Prometheus (`9090`):

```bash
docker compose up -d --build
```

Verifique saúde e documentação interativa:
- Nó 1: `http://localhost:8080/actuator/health` e `http://localhost:8080/swagger-ui.html`
- Nó 2: `http://localhost:8081/actuator/health`
- Prometheus: `http://localhost:9090`

### Exemplo rápido de uso via API

```bash
# 1. Criar job com retentativa configurada
curl -X POST http://127.0.0.1:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-local-api-key-change-me" \
  -d '{
    "name": "invoice-reconciliation",
    "description": "Reconcilia faturas pendentes",
    "handlerType": "FAIL_UNTIL_ATTEMPT",
    "payloadJson": "{\"succeedOnAttempt\":2}",
    "cronExpression": "0 */5 * * * *",
    "timezone": "America/Sao_Paulo",
    "maxRetries": 3,
    "initialBackoffMs": 1000,
    "backoffMultiplier": 2.0,
    "maxBackoffMs": 30000,
    "leaseDurationSeconds": 30
  }'

# 2. Disparar execução manual com idempotência
curl -X POST http://127.0.0.1:8080/api/v1/jobs/<JOB_ID>/trigger \
  -H "X-API-Key: dev-local-api-key-change-me" \
  -H "Idempotency-Key: run-2026-12-07-001" \
  -H "Content-Type: application/json" \
  -d '{}'

# 3. Consultar workers ativos, execuções e DLQ
curl http://localhost:8080/api/v1/workers
curl http://localhost:8080/api/v1/executions
curl http://localhost:8080/api/v1/dlq
```

Handlers embutidos para testes e demonstração: `NOOP`, `SIMULATED_WORK`, `FAIL_UNTIL_ATTEMPT` e `ALWAYS_FAIL`.

## Como rodar os testes

Com JDK 21 e Docker disponíveis (os testes de integração sobem PostgreSQL 16 via Testcontainers):

```bash
./mvnw -B clean verify
```

Para encerrar o ambiente Docker:

```bash
docker compose down -v
```

## Licença

MIT — Copyright (c) 2026 EaRHickenbick.
