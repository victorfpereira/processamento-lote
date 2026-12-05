# Processamento em Lote

Projeto de portfólio que demonstra um pipeline batch com **Spring Boot 3.5** e **Spring Batch**: importação de CSV de clientes com validação, transformação e carga no Postgres, disparo via API, resiliência (skip/retry) e observabilidade mínima.

## O que este projeto demonstra

| Capacidade | Como aparece no código |
|---|---|
| Job multi-step | `validacaoStep` → `transformacaoStep` → `cargaStep` |
| Processamento chunk-oriented | Leitura/processamento/escrita em chunks configuráveis |
| Resiliência | Skip de registros inválidos + retry com backoff na carga |
| Paralelismo controlado | Pool de threads só no step de carga |
| Disparo sob demanda | `POST /api/jobs/importar-clientes` |
| Agendamento opcional | Spring Scheduler (desligado por padrão) |
| Observabilidade | Actuator (`health`, `metrics`, `info`) + logs de job/step |
| Qualidade | Testes de integração (H2) + CI no GitHub Actions |

Escopo deliberadamente enxuto: um domínio (clientes), um job, infraestrutura local com Docker Compose. Sem filas, sem partitioning, sem dashboard custom.

## Stack

- Java 21 · Spring Boot 3.5 · Spring Batch · Spring Data JPA
- Postgres 17 (Docker Compose) · H2 nos testes
- Maven · GitHub Actions (JDK 21 + `mvn verify`)

## Arquitetura

```
CSV (inputFile)
      │
      ▼
┌─────────────────┐
│  validacaoStep  │  lê CSV → valida nome/e-mail → validated.csv
│  (skip inválidos)│
└────────┬────────┘
         ▼
┌─────────────────┐
│transformacaoStep│  normaliza nome/e-mail → transformed.csv
└────────┬────────┘
         ▼
┌─────────────────┐
│    cargaStep    │  persiste em clientes_processados (retry + opcional multi-thread)
└────────┬────────┘
         ▼
      Postgres
```

**Disparo**

- Manual: `BatchJobController` → `JobTriggerService` → `importarClientesJob`
- Agendado (opcional): `ImportarClientesJobScheduler` (mesmo serviço de disparo)

**Pacotes principais**

| Pacote / artefato | Responsabilidade |
|---|---|
| `batch/` | Job, steps, readers/writers, processors, listeners |
| `job/` | Disparo compartilhado e scheduler |
| `web/` | Endpoint HTTP de trigger |
| `domain/` | Entidade JPA e repositório |
| `docker-compose.yml` | Postgres local |
| `.github/workflows/ci.yml` | Build + testes |

Arquivos intermediários UTF-8 ficam em diretório temporário por execução (`IntermediateFileResources`).

## Como rodar a demo

**Requisitos:** Java 21, Maven 3.9+ (ou `./mvnw`), Docker + Docker Compose.

```bash
# 1) Infra
docker compose up -d

# 2) App
./mvnw spring-boot:run
# Windows (PowerShell): .\mvnw.cmd spring-boot:run

# 3) Disparar o job (CSV padrão no classpath)
curl -X POST "http://localhost:8080/api/jobs/importar-clientes"

# 4) (Opcional) Outro arquivo de exemplo
curl -X POST "http://localhost:8080/api/jobs/importar-clientes?inputFile=classpath:data/clientes-demo.csv"

# 5) Saúde
curl http://localhost:8080/actuator/health
```

Postgres local: `jdbc:postgresql://localhost:5432/processamento_lote` · usuário/senha `postgres`/`postgres`.

Por padrão o job **não** sobe no startup e o cron está **desligado** (`app.batch.scheduler.enabled=false`). O endpoint manual cobre a demo.

**Testes**

```bash
./mvnw test
```

Perfil `test` usa H2 em memória (sem Postgres).

## Destaques técnicos

- **Pipeline em três steps** com contratos intermediários claros (`CsvRecord` → `ClienteValidado` → `ClienteTransformado` → `ClienteProcessado`).
- **Skip** de `ValidationException` no step de validação (`skip-limit` configurável); logs `[SKIP]`.
- **Retry com backoff exponencial** no `cargaStep` para falhas transitórias de acesso a dados; logs `[RETRY]`.
- **Throughput**: `chunk-size` e `concurrency` em `application.yml`; validação/transformação single-thread; carga pode usar `taskExecutor`.
- **Logs de execução**: listener de job com status, duração e resumo por step (`read`/`write`/`skip`/`commit`/`rollback`).
- **Actuator enxuto**: só `health`, `metrics` e `info` (sem `env`/`beans`/`heapdump`).
- **CI**: push/PR em `main` → Temurin 21 + `mvn -B verify`.

### Tuning rápido (opcional)

```yml
app:
  batch:
    performance:
      chunk-size: 10
      concurrency: 1   # subir 1 → 2 → 4 só se CPU/DB tiverem folga
    resilience:
      skip-limit: 100
      retry-limit: 3
    scheduler:
      enabled: false
      cron: "0 0/5 * * * *"
      input-file: classpath:data/clientes.csv
```

CSVs de exemplo: `classpath:data/clientes.csv`, `classpath:data/clientes-demo.csv`.

## Estrutura do repositório

```
.github/workflows/ci.yml
docker-compose.yml
src/main/java/.../batch/     # job multi-step + processors/listeners
src/main/java/.../job/       # trigger + scheduler
src/main/java/.../web/       # API de disparo
src/main/java/.../domain/    # persistência
src/main/resources/data/     # CSVs UTF-8
src/test/                    # integração, resiliência, paralelismo, actuator
```
