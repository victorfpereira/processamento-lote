package com.portfolio.processamentolote.batch;

import com.portfolio.processamentolote.batch.listener.BatchStepSkipListener;
import com.portfolio.processamentolote.batch.listener.BatchStepRetryListener;
import com.portfolio.processamentolote.batch.listener.JobExecutionLoggingListener;
import com.portfolio.processamentolote.batch.model.CsvRecord;
import com.portfolio.processamentolote.domain.ClienteProcessado;
import jakarta.validation.ValidationException;
import org.springframework.batch.core.ItemProcessListener;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.launch.support.RunIdIncrementer;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.batch.item.data.RepositoryItemWriter;
import org.springframework.batch.item.file.FlatFileItemReader;
import org.springframework.batch.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.batch.item.support.SynchronizedItemStreamReader;
import org.springframework.batch.item.support.builder.SynchronizedItemStreamReaderBuilder;
import org.springframework.batch.repeat.RepeatOperations;
import org.springframework.batch.repeat.support.TaskExecutorRepeatTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.Resource;
import org.springframework.core.task.TaskExecutor;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.retry.RetryListener;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.transaction.PlatformTransactionManager;

import java.time.OffsetDateTime;
import java.util.Locale;

@Configuration
public class BatchJobConfig {

    @Bean
    public Job importarClientesJob(JobRepository jobRepository,
                                   Step importarClientesStep,
                                   JobExecutionLoggingListener jobExecutionLoggingListener) {
        return new JobBuilder("importarClientesJob", jobRepository)
                .incrementer(new RunIdIncrementer())
                .listener(jobExecutionLoggingListener)
                .start(importarClientesStep)
                .build();
    }

    @Bean
    public Step importarClientesStep(JobRepository jobRepository,
                                     PlatformTransactionManager transactionManager,
                                     SynchronizedItemStreamReader<CsvRecord> csvClienteReader,
                                     ItemProcessor<CsvRecord, ClienteProcessado> clienteProcessor,
                                     RepositoryItemWriter<ClienteProcessado> clienteWriter,
                                     BatchStepSkipListener batchStepSkipListener,
                                     BatchStepRetryListener batchStepRetryListener,
                                     RepeatOperations batchStepOperations,
                                     @Value("${app.batch.performance.chunk-size:${app.batch.resilience.chunk-size:10}}") int chunkSize,
                                     @Value("${app.batch.resilience.skip-limit:100}") int skipLimit,
                                     @Value("${app.batch.resilience.retry-limit:3}") int retryLimit,
                                     @Value("${app.batch.resilience.retry.backoff.initial-interval-ms:200}") long initialIntervalMs,
                                     @Value("${app.batch.resilience.retry.backoff.max-interval-ms:2000}") long maxIntervalMs,
                                     @Value("${app.batch.resilience.retry.backoff.multiplier:2.0}") double multiplier) {
        ExponentialBackOffPolicy backOffPolicy = new ExponentialBackOffPolicy();
        backOffPolicy.setInitialInterval(initialIntervalMs);
        backOffPolicy.setMaxInterval(maxIntervalMs);
        backOffPolicy.setMultiplier(multiplier);

        return new StepBuilder("importarClientesStep", jobRepository)
                .<CsvRecord, ClienteProcessado>chunk(chunkSize, transactionManager)
                .reader(csvClienteReader)
                .processor(clienteProcessor)
                .writer(clienteWriter)
                .faultTolerant()
                .retry(TransientDataAccessException.class)
                .retry(PessimisticLockingFailureException.class)
                .retry(CannotAcquireLockException.class)
                .retryLimit(retryLimit)
                .backOffPolicy(backOffPolicy)
                .skip(ValidationException.class)
                .skipLimit(skipLimit)
                .listener(batchStepSkipListener)
                .listener((RetryListener) batchStepRetryListener)
                .listener((ItemProcessListener<? super CsvRecord, ? super ClienteProcessado>) batchStepRetryListener)
                .stepOperations(batchStepOperations)
                .build();
    }

    @Bean
    @SuppressWarnings("removal")
    public RepeatOperations batchStepOperations(
            TaskExecutor batchTaskExecutor,
            @Value("${app.batch.performance.concurrency:1}") int concurrency) {
        TaskExecutorRepeatTemplate repeatTemplate = new TaskExecutorRepeatTemplate();
        repeatTemplate.setTaskExecutor(batchTaskExecutor);
        // Align in-flight chunk submissions with the pool size (API still required in Batch 5.x).
        repeatTemplate.setThrottleLimit(concurrency);
        return repeatTemplate;
    }

    @Bean
    @StepScope
    public FlatFileItemReader<CsvRecord> csvClienteReader(
            @Value("#{jobParameters['inputFile'] ?: 'classpath:data/clientes.csv'}") Resource inputFile) {
        return new FlatFileItemReaderBuilder<CsvRecord>()
                .name("csvClienteReader")
                .resource(inputFile)
                .linesToSkip(1)
                .delimited()
                .names("nome", "email")
                .targetType(CsvRecord.class)
                .build();
    }

    @Bean
    public SynchronizedItemStreamReader<CsvRecord> synchronizedCsvClienteReader(
            FlatFileItemReader<CsvRecord> csvClienteReader) {
        return new SynchronizedItemStreamReaderBuilder<CsvRecord>()
                .delegate(csvClienteReader)
                .build();
    }

    @Bean
    public TaskExecutor batchTaskExecutor(
            @Value("${app.batch.performance.concurrency:1}") int concurrency) {
        ThreadPoolTaskExecutor taskExecutor = new ThreadPoolTaskExecutor();
        taskExecutor.setThreadNamePrefix("batch-import-");
        taskExecutor.setCorePoolSize(concurrency);
        taskExecutor.setMaxPoolSize(concurrency);
        taskExecutor.setQueueCapacity(concurrency * 2);
        taskExecutor.setWaitForTasksToCompleteOnShutdown(true);
        taskExecutor.initialize();
        return taskExecutor;
    }

    @Bean
    public ItemProcessor<CsvRecord, ClienteProcessado> clienteProcessor() {
        return item -> {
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
