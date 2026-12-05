package com.portfolio.processamentolote.batch;

import com.portfolio.processamentolote.domain.ClienteProcessado;
import com.portfolio.processamentolote.domain.ClienteProcessadoRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@ActiveProfiles("test")
class ImportarClientesJobIntegrationTest {

    @Autowired
    private JobLauncher jobLauncher;

    @Autowired
    private Job importarClientesJob;

    @Autowired
    private ClienteProcessadoRepository repository;

    @BeforeEach
    void setup() {
        repository.deleteAll();
    }

    @Test
    void deveImportarCsvParaBancoEmTresSteps() throws Exception {
        JobExecution execution = jobLauncher.run(importarClientesJob, new JobParametersBuilder()
                .addString("inputFile", "classpath:data/clientes-teste.csv")
                .addLong("run.id", System.nanoTime())
                .toJobParameters());

        assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(execution.getStepExecutions())
                .extracting(StepExecution::getStepName)
                .containsExactlyInAnyOrder(
                        BatchJobConfig.STEP_VALIDACAO,
                        BatchJobConfig.STEP_TRANSFORMACAO,
                        BatchJobConfig.STEP_CARGA
                );

        List<ClienteProcessado> clientes = repository.findAll();
        assertThat(clientes).hasSize(2);
        assertThat(clientes).extracting(ClienteProcessado::getNomeNormalizado)
                .containsExactlyInAnyOrder("JOAO DA SILVA", "MARIA COSTA");
        assertThat(clientes).extracting(ClienteProcessado::getEmail)
                .containsExactlyInAnyOrder("joao@example.com", "maria.costa@example.com");
    }

    @Test
    void devePularRegistroComErroDeValidacaoNoStepDeValidacao() throws Exception {
        JobExecution execution = jobLauncher.run(importarClientesJob, new JobParametersBuilder()
                .addString("inputFile", "classpath:data/clientes-teste-com-invalido.csv")
                .addLong("run.id", System.nanoTime())
                .toJobParameters());

        assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

        StepExecution validacao = stepPorNome(execution, BatchJobConfig.STEP_VALIDACAO);
        assertThat(validacao.getProcessSkipCount()).isEqualTo(1);
        assertThat(repository.count()).isEqualTo(2);
    }

    private StepExecution stepPorNome(JobExecution execution, String stepName) {
        return execution.getStepExecutions().stream()
                .filter(step -> stepName.equals(step.getStepName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Step não encontrado: " + stepName));
    }
}
