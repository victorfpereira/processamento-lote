package com.portfolio.processamentolote.batch;

import com.portfolio.processamentolote.batch.listener.BatchStepRetryListener;
import com.portfolio.processamentolote.batch.listener.BatchStepSkipListener;
import com.portfolio.processamentolote.batch.listener.JobExecutionLoggingListener;
import com.portfolio.processamentolote.batch.model.ClienteTransformado;
import com.portfolio.processamentolote.batch.model.ClienteValidado;
import com.portfolio.processamentolote.batch.model.CsvRecord;
import com.portfolio.processamentolote.batch.processor.ClienteCargaProcessor;
import com.portfolio.processamentolote.batch.processor.ClienteTransformacaoProcessor;
import com.portfolio.processamentolote.batch.processor.ClienteValidacaoProcessor;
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
import org.springframework.batch.item.data.RepositoryItemWriter;
import org.springframework.batch.item.file.FlatFileItemReader;
import org.springframework.batch.item.file.FlatFileItemWriter;
import org.springframework.batch.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.batch.item.file.builder.FlatFileItemWriterBuilder;
import org.springframework.batch.item.file.transform.BeanWrapperFieldExtractor;
import org.springframework.batch.item.file.transform.DelimitedLineAggregator;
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

import java.nio.charset.StandardCharsets;

@Configuration
public class BatchJobConfig {

    public static final String STEP_VALIDACAO = "validacaoStep";
    public static final String STEP_TRANSFORMACAO = "transformacaoStep";
    public static final String STEP_CARGA = "cargaStep";

    @Bean
    public Job importarClientesJob(JobRepository jobRepository,
                                   Step validacaoStep,
                                   Step transformacaoStep,
                                   Step cargaStep,
                                   JobExecutionLoggingListener jobExecutionLoggingListener) {
        return new JobBuilder("importarClientesJob", jobRepository)
                .incrementer(new RunIdIncrementer())
                .listener(jobExecutionLoggingListener)
                .start(validacaoStep)
                .next(transformacaoStep)
                .next(cargaStep)
                .build();
    }

    @Bean
    public Step validacaoStep(JobRepository jobRepository,
                              PlatformTransactionManager transactionManager,
                              FlatFileItemReader<CsvRecord> csvClienteReader,
                              ClienteValidacaoProcessor clienteValidacaoProcessor,
                              FlatFileItemWriter<ClienteValidado> clienteValidadoWriter,
                              BatchStepSkipListener batchStepSkipListener,
                              @Value("${app.batch.performance.chunk-size:${app.batch.resilience.chunk-size:10}}") int chunkSize,
                              @Value("${app.batch.resilience.skip-limit:100}") int skipLimit) {
        return new StepBuilder(STEP_VALIDACAO, jobRepository)
                .<CsvRecord, ClienteValidado>chunk(chunkSize, transactionManager)
                .reader(csvClienteReader)
                .processor(clienteValidacaoProcessor)
                .writer(clienteValidadoWriter)
                .faultTolerant()
                .skip(ValidationException.class)
                .skipLimit(skipLimit)
                .listener(batchStepSkipListener)
                .build();
    }

    @Bean
    public Step transformacaoStep(JobRepository jobRepository,
                                  PlatformTransactionManager transactionManager,
                                  FlatFileItemReader<ClienteValidado> clienteValidadoReader,
                                  ClienteTransformacaoProcessor clienteTransformacaoProcessor,
                                  FlatFileItemWriter<ClienteTransformado> clienteTransformadoWriter,
                                  @Value("${app.batch.performance.chunk-size:${app.batch.resilience.chunk-size:10}}") int chunkSize) {
        return new StepBuilder(STEP_TRANSFORMACAO, jobRepository)
                .<ClienteValidado, ClienteTransformado>chunk(chunkSize, transactionManager)
                .reader(clienteValidadoReader)
                .processor(clienteTransformacaoProcessor)
                .writer(clienteTransformadoWriter)
                .build();
    }

    @Bean
    public Step cargaStep(JobRepository jobRepository,
                          PlatformTransactionManager transactionManager,
                          SynchronizedItemStreamReader<ClienteTransformado> synchronizedClienteTransformadoReader,
                          ClienteCargaProcessor clienteCargaProcessor,
                          RepositoryItemWriter<ClienteProcessado> clienteWriter,
                          BatchStepRetryListener batchStepRetryListener,
                          RepeatOperations batchStepOperations,
                          @Value("${app.batch.performance.chunk-size:${app.batch.resilience.chunk-size:10}}") int chunkSize,
                          @Value("${app.batch.resilience.retry-limit:3}") int retryLimit,
                          @Value("${app.batch.resilience.retry.backoff.initial-interval-ms:200}") long initialIntervalMs,
                          @Value("${app.batch.resilience.retry.backoff.max-interval-ms:2000}") long maxIntervalMs,
                          @Value("${app.batch.resilience.retry.backoff.multiplier:2.0}") double multiplier) {
        ExponentialBackOffPolicy backOffPolicy = new ExponentialBackOffPolicy();
        backOffPolicy.setInitialInterval(initialIntervalMs);
        backOffPolicy.setMaxInterval(maxIntervalMs);
        backOffPolicy.setMultiplier(multiplier);

        return new StepBuilder(STEP_CARGA, jobRepository)
                .<ClienteTransformado, ClienteProcessado>chunk(chunkSize, transactionManager)
                .reader(synchronizedClienteTransformadoReader)
                .processor(clienteCargaProcessor)
                .writer(clienteWriter)
                .faultTolerant()
                .retry(TransientDataAccessException.class)
                .retry(PessimisticLockingFailureException.class)
                .retry(CannotAcquireLockException.class)
                .retryLimit(retryLimit)
                .backOffPolicy(backOffPolicy)
                .listener((RetryListener) batchStepRetryListener)
                .listener((ItemProcessListener<? super ClienteTransformado, ? super ClienteProcessado>) batchStepRetryListener)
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
                .encoding(StandardCharsets.UTF_8.name())
                .linesToSkip(1)
                .delimited()
                .names("nome", "email")
                .targetType(CsvRecord.class)
                .build();
    }

    @Bean
    @StepScope
    public FlatFileItemWriter<ClienteValidado> clienteValidadoWriter(IntermediateFileResources intermediateFiles) {
        DelimitedLineAggregator<ClienteValidado> aggregator = new DelimitedLineAggregator<>();
        aggregator.setDelimiter(",");
        BeanWrapperFieldExtractor<ClienteValidado> extractor = new BeanWrapperFieldExtractor<>();
        extractor.setNames(new String[]{"nome", "email"});
        aggregator.setFieldExtractor(extractor);

        return new FlatFileItemWriterBuilder<ClienteValidado>()
                .name("clienteValidadoWriter")
                .resource(intermediateFiles.validatedResource())
                .encoding(StandardCharsets.UTF_8.name())
                .headerCallback(writer -> writer.write("nome,email"))
                .lineAggregator(aggregator)
                .build();
    }

    @Bean
    @StepScope
    public FlatFileItemReader<ClienteValidado> clienteValidadoReader(IntermediateFileResources intermediateFiles) {
        return new FlatFileItemReaderBuilder<ClienteValidado>()
                .name("clienteValidadoReader")
                .resource(intermediateFiles.validatedResource())
                .encoding(StandardCharsets.UTF_8.name())
                .linesToSkip(1)
                .delimited()
                .names("nome", "email")
                .targetType(ClienteValidado.class)
                .build();
    }

    @Bean
    @StepScope
    public FlatFileItemWriter<ClienteTransformado> clienteTransformadoWriter(IntermediateFileResources intermediateFiles) {
        DelimitedLineAggregator<ClienteTransformado> aggregator = new DelimitedLineAggregator<>();
        aggregator.setDelimiter(",");
        BeanWrapperFieldExtractor<ClienteTransformado> extractor = new BeanWrapperFieldExtractor<>();
        extractor.setNames(new String[]{"nomeOriginal", "nomeNormalizado", "email"});
        aggregator.setFieldExtractor(extractor);

        return new FlatFileItemWriterBuilder<ClienteTransformado>()
                .name("clienteTransformadoWriter")
                .resource(intermediateFiles.transformedResource())
                .encoding(StandardCharsets.UTF_8.name())
                .headerCallback(writer -> writer.write("nomeOriginal,nomeNormalizado,email"))
                .lineAggregator(aggregator)
                .build();
    }

    @Bean
    @StepScope
    public FlatFileItemReader<ClienteTransformado> clienteTransformadoReader(IntermediateFileResources intermediateFiles) {
        return new FlatFileItemReaderBuilder<ClienteTransformado>()
                .name("clienteTransformadoReader")
                .resource(intermediateFiles.transformedResource())
                .encoding(StandardCharsets.UTF_8.name())
                .linesToSkip(1)
                .delimited()
                .names("nomeOriginal", "nomeNormalizado", "email")
                .targetType(ClienteTransformado.class)
                .build();
    }

    @Bean
    public SynchronizedItemStreamReader<ClienteTransformado> synchronizedClienteTransformadoReader(
            FlatFileItemReader<ClienteTransformado> clienteTransformadoReader) {
        return new SynchronizedItemStreamReaderBuilder<ClienteTransformado>()
                .delegate(clienteTransformadoReader)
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
}
