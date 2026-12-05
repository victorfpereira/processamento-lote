package com.portfolio.processamentolote.batch;

import com.portfolio.processamentolote.batch.model.CsvRecord;
import com.portfolio.processamentolote.domain.ClienteProcessado;
import com.portfolio.processamentolote.domain.ClienteProcessadoRepository;
import jakarta.validation.ValidationException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.test.context.ActiveProfiles;

import java.time.OffsetDateTime;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "app.batch.resilience.retry-limit=2",
        "app.batch.resilience.skip-limit=0",
        "app.batch.resilience.retry.backoff.initial-interval-ms=1",
        "app.batch.resilience.retry.backoff.max-interval-ms=2",
        "app.batch.resilience.retry.backoff.multiplier=1.0"
})
@ActiveProfiles("test")
class ImportarClientesJobResilienceIntegrationTest {

    private static final AtomicBoolean FORCE_TRANSIENT_FAILURE = new AtomicBoolean(false);
    private static final AtomicInteger TRANSIENT_ATTEMPTS = new AtomicInteger(0);

    @Autowired
    private JobLauncher jobLauncher;

    @Autowired
    private Job importarClientesJob;

    @Autowired
    private ClienteProcessadoRepository repository;

    @BeforeEach
    void setup() {
        FORCE_TRANSIENT_FAILURE.set(false);
        TRANSIENT_ATTEMPTS.set(0);
        repository.deleteAll();
    }

    @Test
    void deveFalharQuandoRetryEsgotarRespeitandoRetryLimit() throws Exception {
        FORCE_TRANSIENT_FAILURE.set(true);

        JobExecution execution = jobLauncher.run(importarClientesJob, new JobParametersBuilder()
                .addString("inputFile", "classpath:data/clientes-teste.csv")
                .addLong("run.id", System.nanoTime())
                .toJobParameters());

        assertThat(execution.getStatus()).isEqualTo(BatchStatus.FAILED);
        StepExecution stepExecution = execution.getStepExecutions().iterator().next();
        assertThat(stepExecution.getStatus().name()).isEqualTo("FAILED");
        // retry-limit=2 => 1 tentativa inicial + retries até esgotar (3 processamentos no Batch 5.x)
        assertThat(TRANSIENT_ATTEMPTS.get()).isEqualTo(3);
        assertThat(repository.count()).isZero();
    }

    @Test
    void deveFalharQuandoSkipLimitForZero() throws Exception {
        JobExecution execution = jobLauncher.run(importarClientesJob, new JobParametersBuilder()
                .addString("inputFile", "classpath:data/clientes-teste-com-invalido.csv")
                .addLong("run.id", System.nanoTime())
                .toJobParameters());

        assertThat(execution.getStatus()).isEqualTo(BatchStatus.FAILED);

        StepExecution stepExecution = execution.getStepExecutions().iterator().next();
        assertThat(stepExecution.getProcessSkipCount()).isZero();
        assertThat(execution.getAllFailureExceptions())
                .anyMatch(ex -> ex.getClass().getSimpleName().contains("SkipLimitExceededException"));
        assertThat(repository.count()).isZero();
    }

    @TestConfiguration
    static class ResilienceProcessorTestConfig {

        @Bean
        @Primary
        ItemProcessor<CsvRecord, ClienteProcessado> testClienteProcessor() {
            return item -> {
                if (FORCE_TRANSIENT_FAILURE.get() && "JOAO@example.com".equalsIgnoreCase(item.email())) {
                    TRANSIENT_ATTEMPTS.incrementAndGet();
                    throw new TransientDataAccessResourceException("falha transitória simulada");
                }
                if (item.nome() == null || item.nome().isBlank()) {
                    throw new ValidationException("Nome vazio para e-mail " + item.email());
                }
                if (item.email() == null || item.email().isBlank()) {
                    throw new ValidationException("E-mail vazio para nome " + item.nome());
                }

                ClienteProcessado cliente = new ClienteProcessado();
                cliente.setNomeOriginal(item.nome().trim());
                cliente.setNomeNormalizado(item.nome().trim().toUpperCase(Locale.ROOT));
                cliente.setEmail(item.email().trim().toLowerCase(Locale.ROOT));
                cliente.setProcessadoEm(OffsetDateTime.now());
                return cliente;
            };
        }
    }
}
