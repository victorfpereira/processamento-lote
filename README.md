# Processamento em Lote com Spring Batch

Primeiro incremento funcional de um projeto de portfólio com processamento batch:

- Spring Boot 3.5.x + Java 21
- Spring Batch
- Postgres via Docker Compose
- Job que lê CSV, processa e grava no banco
- Endpoint simples para disparar job com `inputFile`
- Agendamento opcional via Spring Scheduler (enable/cron em `application.yml`)
- Observabilidade básica com Spring Boot Actuator (health + metrics)
- Logs e tratamento básico de falhas
- Testes básicos

## Escolha de versão (racional para portfólio)

O projeto usa **Spring Boot 3.5.x** para equilibrar:

- **Estabilidade de linha**: versão estável e madura para demonstração em portfólio;
- **Compatibilidade atual**: alinhamento com Java 21 e ecossistema Spring 6.x;
- **Manutenção simples**: permanece na mesma linha menor (`3.5.x`) para receber correções sem mudanças bruscas de comportamento.

## Requisitos

- Java 21
- Maven 3.9+
- Docker + Docker Compose

## Subir infraestrutura (Postgres)

```bash
docker compose up -d
```

Banco disponível em:

- URL: `jdbc:postgresql://localhost:5432/processamento_lote`
- Usuário: `postgres`
- Senha: `postgres`

## Rodar a aplicação

```bash
./mvnw spring-boot:run
```

Ou, se preferir Maven instalado:

```bash
mvn spring-boot:run
```

> Por padrão, o job **não roda no startup** nem por cron (`app.batch.scheduler.enabled=false`).  
> O disparo manual por endpoint continua disponível para testes e demonstração.

## Disparar job via endpoint (inputFile)

Endpoint:

- `POST /api/jobs/importar-clientes`

Disparo usando arquivo padrão (`classpath:data/clientes.csv`):

```bash
curl -X POST "http://localhost:8080/api/jobs/importar-clientes"
```

Disparo com arquivo alternativo de exemplo:

```bash
curl -X POST "http://localhost:8080/api/jobs/importar-clientes?inputFile=classpath:data/clientes-demo.csv"
```

## Agendamento (Spring Scheduler)

O job de importação também pode ser disparado por cron, de forma independente do endpoint manual.

Parâmetros em `application.yml`:

```yml
app:
  batch:
    scheduler:
      enabled: false
      cron: "0 0/5 * * * *"
      input-file: classpath:data/clientes.csv
```

- `enabled`: liga/desliga o bean do scheduler (`false` por padrão);
- `cron`: expressão cron do Spring (padrão: a cada 5 minutos);
- `input-file`: arquivo usado no disparo agendado.

Para ativar localmente:

```yml
app:
  batch:
    scheduler:
      enabled: true
```

O endpoint `POST /api/jobs/importar-clientes` continua funcionando com o scheduler ligado ou desligado.

## Observabilidade

Superfície mínima do Actuator (sem `env`/`beans`/`heapdump`):

| Endpoint | Uso |
|---|---|
| `GET /actuator/health` | Saúde da aplicação (`UP`/`DOWN`) |
| `GET /actuator/metrics` | Lista de métricas (inclui JVM, HTTP e batch quando disponíveis) |
| `GET /actuator/info` | Metadados básicos do app |

Consultas rápidas:

```bash
curl http://localhost:8080/actuator/health
curl http://localhost:8080/actuator/metrics
curl "http://localhost:8080/actuator/metrics/jvm.memory.used"
```

Após disparar o job, os logs trazem início/fim com `status`, `duraçãoMs` e resumo por step (`read`/`write`/`skip`/`commit`/`rollback`).

Configuração em `application.yml` (`management.endpoints.web.exposure.include`). Detalhes de health ficam em `when_authorized` (sem Spring Security = só o status agregado).

## Comportamento do job

1. Lê CSV com colunas `nome,email`;
2. Normaliza nome para maiúsculas e e-mail para minúsculas;
3. Grava em `clientes_processados`;
4. Registros inválidos (nome/e-mail vazio) são ignorados com log de `WARN`.

## Resiliência

- Falhas transitórias no step (ex.: exceções de acesso a dados transitórias) usam **retry com backoff exponencial**.
- Erros de validação (`ValidationException`) continuam com **skip**, sem interromper o job.
- Os logs foram separados:
  - `[RETRY]` para tentativas de reprocessamento;
  - `[SKIP]` para registros descartados por validação.

Parâmetros de tuning em `application.yml`:

```yml
app:
  batch:
    performance:
      chunk-size: 10
      concurrency: 1
      throttle-limit: 1
    resilience:
      chunk-size: 10
      skip-limit: 100
      retry-limit: 3
      retry:
        backoff:
          initial-interval-ms: 200
          max-interval-ms: 2000
          multiplier: 2.0
```

## Paralelismo e throughput (incremento atual)

O step `importarClientesStep` suporta execução paralela com `taskExecutor` para aumentar throughput sem partir para partitioning neste estágio.

- `app.batch.performance.concurrency`: tamanho do pool de threads;
- `app.batch.performance.throttle-limit`: quantos chunks podem executar em paralelo no step;
- `app.batch.performance.chunk-size`: tamanho do chunk para commit.

> Compatibilidade: `app.batch.resilience.chunk-size` foi mantido e continua como fallback para `performance.chunk-size`.

### Trade-offs práticos

- **Mais concorrência** pode aumentar throughput, mas também aumenta contenção em banco (locks/retries);
- **Chunks menores** reduzem latência por item e melhoram distribuição entre threads, mas geram mais commits;
- **Chunks maiores** reduzem overhead de commit, porém elevam custo de rollback em falha;
- Em step multi-thread, a ordem de processamento/gravação não é determinística.

### Quando aumentar paralelismo

Aumente gradualmente `concurrency` e `throttle-limit` quando:

1. CPU e conexões de banco ainda estiverem com folga;
2. `skip/retry` não estiverem crescendo por contenção;
3. O ganho de throughput compensar a perda de previsibilidade de ordem.

Sugestão para laboratório: subir de `1 -> 2 -> 4` e observar tempo total do job + logs de retry.

### Dados de exemplo disponíveis

- `classpath:data/clientes.csv`
- `classpath:data/clientes-demo.csv`

## Executar testes

```bash
mvn test
```

Os testes usam perfil `test` com banco em memória H2.

## CI (GitHub Actions)

O repositório tem um workflow em `.github/workflows/ci.yml` que roda em todo **push** e **pull request** para `main`:

1. Checkout do código
2. Setup do **JDK 21** (Temurin) com cache do Maven
3. `mvn -B verify` (compila, executa testes e valida o pacote)

Não é necessário Postgres no CI: os testes usam H2 em memória (perfil `test`).

Para acompanhar o status: aba **Actions** do repositório no GitHub.

## Estrutura principal

- `.github/workflows/ci.yml`: pipeline CI (build + testes Maven, JDK 21)
- `docker-compose.yml`: infraestrutura do Postgres
- `src/main/java/.../batch`: configuração do job, step e listeners
- `src/main/java/.../batch/listener/JobExecutionLoggingListener.java`: logs de início/fim/resumo do job
- `src/main/java/.../job/JobTriggerService.java`: disparo compartilhado do job
- `src/main/java/.../job/ImportarClientesJobScheduler.java`: agendamento opcional via cron
- `src/main/java/.../web/BatchJobController.java`: endpoint de disparo do job
- `src/main/resources/data/*.csv`: arquivos CSV de exemplo
- `src/test`: testes de contexto, integração do job e Actuator

