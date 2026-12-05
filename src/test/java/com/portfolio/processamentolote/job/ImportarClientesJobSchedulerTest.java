package com.portfolio.processamentolote.job;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.batch.core.BatchStatus;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ImportarClientesJobSchedulerTest {

    @Mock
    private JobTriggerService jobTriggerService;

    @Test
    void deveDispararImportacaoComArquivoConfigurado() throws Exception {
        String inputFile = "classpath:data/clientes-demo.csv";
        when(jobTriggerService.dispararImportacao(inputFile))
                .thenReturn(new JobTriggerResult(1L, BatchStatus.COMPLETED, "importarClientesJob", inputFile));

        ImportarClientesJobScheduler scheduler = new ImportarClientesJobScheduler(jobTriggerService, inputFile);
        scheduler.dispararImportacaoAgendada();

        verify(jobTriggerService).dispararImportacao(inputFile);
    }

    @Test
    void deveAbsorverFalhaDoDisparoSemPropagar() throws Exception {
        String inputFile = "classpath:data/clientes.csv";
        when(jobTriggerService.dispararImportacao(inputFile))
                .thenThrow(new IllegalStateException("falha simulada"));

        ImportarClientesJobScheduler scheduler = new ImportarClientesJobScheduler(jobTriggerService, inputFile);
        scheduler.dispararImportacaoAgendada();

        verify(jobTriggerService).dispararImportacao(inputFile);
    }
}
