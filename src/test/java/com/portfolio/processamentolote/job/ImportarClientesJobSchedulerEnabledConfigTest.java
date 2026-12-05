package com.portfolio.processamentolote.job;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@ActiveProfiles("test")
@TestPropertySource(properties = {
        "app.batch.scheduler.enabled=true",
        "app.batch.scheduler.cron=0 0/10 * * * *",
        "app.batch.scheduler.input-file=classpath:data/clientes-demo.csv"
})
class ImportarClientesJobSchedulerEnabledConfigTest {

    @Autowired
    private ApplicationContext applicationContext;

    @Autowired
    private ImportarClientesJobScheduler scheduler;

    @Test
    void deveRegistrarSchedulerQuandoHabilitado() {
        assertThat(applicationContext.getBeanNamesForType(ImportarClientesJobScheduler.class)).hasSize(1);
        assertThat(scheduler).isNotNull();
    }
}
