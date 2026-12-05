package com.portfolio.processamentolote.batch;

import com.portfolio.processamentolote.batch.model.CsvRecord;
import com.portfolio.processamentolote.domain.ClienteProcessado;
import com.portfolio.processamentolote.domain.ClienteProcessadoRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.test.context.ActiveProfiles;

import java.time.OffsetDateTime;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "app.batch.performance.chunk-size=1",
        "app.batch.performance.concurrency=4"
})
@ActiveProfiles("test")
class ImportarClientesJobParallelIntegrationTest {

    private static final Set<String> THREAD_NAMES = ConcurrentHashMap.newKeySet();

    @Autowired
    private JobLauncher jobLauncher;

    @Autowired
    private Job importarClientesJob;

    @Autowired
    private ClienteProcessadoRepository repository;

    @BeforeEach
    void setup() {
        THREAD_NAMES.clear();
        repository.deleteAll();
    }

    @Test
    void deveProcessarComMultiplasThreadsQuandoConcorrenciaMaiorQueUm() throws Exception {
        JobExecution execution = jobLauncher.run(importarClientesJob, new JobParametersBuilder()
                .addString("inputFile", "classpath:data/clientes-teste-paralelo.csv")
                .addLong("run.id", System.nanoTime())
                .toJobParameters());

        assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(repository.count()).isEqualTo(20);
        assertThat(THREAD_NAMES.size()).isGreaterThan(1);
        assertThat(THREAD_NAMES).allMatch(name -> name.startsWith("batch-import-"));
    }

    @TestConfiguration
    static class ParallelProcessorTestConfig {

        @Bean(name = "clienteProcessor")
        @Primary
        ItemProcessor<CsvRecord, ClienteProcessado> testClienteProcessor() {
            return item -> {
                THREAD_NAMES.add(Thread.currentThread().getName());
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
