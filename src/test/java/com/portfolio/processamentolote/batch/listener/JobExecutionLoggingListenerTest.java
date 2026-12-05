package com.portfolio.processamentolote.batch.listener;

import org.junit.jupiter.api.Test;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobInstance;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.StepExecution;

import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;

class JobExecutionLoggingListenerTest {

    private final JobExecutionLoggingListener listener = new JobExecutionLoggingListener();

    @Test
    void deveCalcularDuracaoEmMillis() {
        JobExecution execution = criarJobExecution();
        execution.setStartTime(LocalDateTime.of(2026, 12, 5, 10, 0, 0));
        execution.setEndTime(LocalDateTime.of(2026, 12, 5, 10, 0, 2));

        assertThat(listener.calcularDuracaoMs(execution)).isEqualTo(2000L);
    }

    @Test
    void deveMontarResumoComContadoresDoStep() {
        JobExecution execution = criarJobExecution();
        StepExecution step = new StepExecution("importarClientesStep", execution);
        step.setReadCount(10);
        step.setWriteCount(8);
        step.setProcessSkipCount(2);
        step.setCommitCount(2);
        step.setRollbackCount(0);
        execution.addStepExecutions(java.util.List.of(step));

        String resumo = listener.montarResumo(execution);

        assertThat(resumo).contains("step=importarClientesStep")
                .contains("read=10")
                .contains("write=8")
                .contains("skip=2")
                .contains("commit=2")
                .contains("rollback=0");
    }

    @Test
    void deveRegistrarInicioEFimSemLancarExcecao() {
        JobExecution execution = criarJobExecution();
        execution.setStartTime(LocalDateTime.now().minusSeconds(1));
        execution.setEndTime(LocalDateTime.now());
        execution.setStatus(BatchStatus.COMPLETED);
        execution.setExitStatus(ExitStatus.COMPLETED);

        listener.beforeJob(execution);
        listener.afterJob(execution);
    }

    private JobExecution criarJobExecution() {
        JobInstance instance = new JobInstance(1L, "importarClientesJob");
        JobExecution execution = new JobExecution(instance, 42L, new JobParameters());
        execution.setStatus(BatchStatus.STARTING);
        return execution;
    }
}
