package com.portfolio.processamentolote.batch.listener;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobExecutionListener;
import org.springframework.batch.core.StepExecution;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.stream.Collectors;

@Component
public class JobExecutionLoggingListener implements JobExecutionListener {

    private static final Logger LOGGER = LoggerFactory.getLogger(JobExecutionLoggingListener.class);

    @Override
    public void beforeJob(JobExecution jobExecution) {
        LOGGER.info(
                "Início do job name={} executionId={} status={} parâmetros={}",
                jobExecution.getJobInstance().getJobName(),
                jobExecution.getId(),
                jobExecution.getStatus(),
                jobExecution.getJobParameters()
        );
    }

    @Override
    public void afterJob(JobExecution jobExecution) {
        long durationMs = calcularDuracaoMs(jobExecution);
        String resumo = montarResumo(jobExecution);
        String jobName = jobExecution.getJobInstance().getJobName();
        BatchStatus status = jobExecution.getStatus();

        if (status == BatchStatus.COMPLETED) {
            LOGGER.info(
                    "Fim do job name={} executionId={} status={} exitStatus={} duraçãoMs={} resumo={}",
                    jobName,
                    jobExecution.getId(),
                    status,
                    jobExecution.getExitStatus(),
                    durationMs,
                    resumo
            );
            return;
        }

        LOGGER.error(
                "Fim do job name={} executionId={} status={} exitStatus={} duraçãoMs={} resumo={} exceções={}",
                jobName,
                jobExecution.getId(),
                status,
                jobExecution.getExitStatus(),
                durationMs,
                resumo,
                jobExecution.getAllFailureExceptions().stream().map(Throwable::getMessage).toList()
        );
    }

    long calcularDuracaoMs(JobExecution jobExecution) {
        LocalDateTime start = jobExecution.getStartTime();
        LocalDateTime end = jobExecution.getEndTime();
        if (start == null) {
            return 0L;
        }
        LocalDateTime fim = end != null ? end : LocalDateTime.now();
        return Math.max(0L, Duration.between(start, fim).toMillis());
    }

    String montarResumo(JobExecution jobExecution) {
        if (jobExecution.getStepExecutions().isEmpty()) {
            return "steps=0";
        }

        return jobExecution.getStepExecutions().stream()
                .map(this::formatarStep)
                .collect(Collectors.joining("; "));
    }

    private String formatarStep(StepExecution step) {
        long skips = step.getReadSkipCount()
                + step.getProcessSkipCount()
                + step.getWriteSkipCount();
        return "step=%s read=%d write=%d skip=%d commit=%d rollback=%d"
                .formatted(
                        step.getStepName(),
                        step.getReadCount(),
                        step.getWriteCount(),
                        skips,
                        step.getCommitCount(),
                        step.getRollbackCount()
                );
    }
}
