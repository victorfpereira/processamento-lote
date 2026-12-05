package com.portfolio.processamentolote.batch.listener;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.SkipListener;
import org.springframework.stereotype.Component;

@Component
public class BatchStepSkipListener implements SkipListener<Object, Object> {

    private static final Logger LOGGER = LoggerFactory.getLogger(BatchStepSkipListener.class);

    @Override
    public void onSkipInRead(Throwable throwable) {
        LOGGER.warn("[SKIP] registro ignorado durante leitura: {}", throwable.getMessage());
    }

    @Override
    public void onSkipInWrite(Object item, Throwable throwable) {
        LOGGER.warn("[SKIP] registro ignorado durante escrita: {} - {}", item, throwable.getMessage());
    }

    @Override
    public void onSkipInProcess(Object item, Throwable throwable) {
        LOGGER.warn("[SKIP] registro ignorado no processamento: {} - {}", item, throwable.getMessage());
    }
}
