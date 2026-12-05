package com.portfolio.processamentolote.job;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "app.batch.scheduler", name = "enabled", havingValue = "true")
public class ImportarClientesJobScheduler {

    private static final Logger log = LoggerFactory.getLogger(ImportarClientesJobScheduler.class);

    private final JobTriggerService jobTriggerService;
    private final String inputFile;

    public ImportarClientesJobScheduler(
            JobTriggerService jobTriggerService,
            @Value("${app.batch.scheduler.input-file:classpath:data/clientes.csv}") String inputFile) {
        this.jobTriggerService = jobTriggerService;
        this.inputFile = inputFile;
    }

    @Scheduled(cron = "${app.batch.scheduler.cron}")
    public void dispararImportacaoAgendada() {
        try {
            JobTriggerResult result = jobTriggerService.dispararImportacao(inputFile);
            log.info(
                    "[SCHEDULER] Job {} disparado. executionId={}, status={}, inputFile={}",
                    result.jobName(),
                    result.executionId(),
                    result.status(),
                    result.inputFile()
            );
        } catch (Exception exception) {
            log.error("[SCHEDULER] Falha ao disparar job agendado. inputFile={}", inputFile, exception);
        }
    }
}
