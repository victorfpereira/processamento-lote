package com.portfolio.processamentolote.batch.listener;

import com.portfolio.processamentolote.batch.model.ClienteTransformado;
import com.portfolio.processamentolote.domain.ClienteProcessado;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.ItemProcessListener;
import org.springframework.batch.core.scope.context.StepContext;
import org.springframework.batch.core.scope.context.StepSynchronizationManager;
import org.springframework.retry.RetryCallback;
import org.springframework.retry.RetryContext;
import org.springframework.retry.RetryListener;
import org.springframework.stereotype.Component;

@Component
public class BatchStepRetryListener implements RetryListener, ItemProcessListener<ClienteTransformado, ClienteProcessado> {

    private static final Logger LOGGER = LoggerFactory.getLogger(BatchStepRetryListener.class);
    private static final ThreadLocal<String> CURRENT_ITEM_IDENTIFIER = new ThreadLocal<>();

    @Override
    public void beforeProcess(ClienteTransformado item) {
        CURRENT_ITEM_IDENTIFIER.set(buildItemIdentifier(item));
    }

    @Override
    public void afterProcess(ClienteTransformado item, ClienteProcessado result) {
        CURRENT_ITEM_IDENTIFIER.remove();
    }

    @Override
    public void onProcessError(ClienteTransformado item, Exception e) {
        CURRENT_ITEM_IDENTIFIER.set(buildItemIdentifier(item));
    }

    @Override
    public <T, E extends Throwable> void onError(RetryContext context,
                                                 RetryCallback<T, E> callback,
                                                 Throwable throwable) {
        LOGGER.warn(
                "[RETRY] step={} item={} tentativa={} erro={}",
                resolveStepName(),
                resolveItemIdentifier(context),
                context.getRetryCount(),
                throwable.getMessage()
        );
    }

    private String resolveStepName() {
        StepContext stepContext = StepSynchronizationManager.getContext();
        if (stepContext == null || stepContext.getStepName() == null) {
            return "desconhecido";
        }
        return stepContext.getStepName();
    }

    private String resolveItemIdentifier(RetryContext context) {
        String itemIdentifier = CURRENT_ITEM_IDENTIFIER.get();
        if (itemIdentifier != null) {
            return itemIdentifier;
        }
        Object contextItem = context.getAttribute("item");
        if (contextItem instanceof ClienteTransformado transformado) {
            return buildItemIdentifier(transformado);
        }
        return "desconhecido";
    }

    private String buildItemIdentifier(ClienteTransformado item) {
        if (item == null) {
            return "desconhecido";
        }
        String email = item.email() == null || item.email().isBlank() ? "sem-email" : item.email();
        String nome = item.nomeOriginal() == null || item.nomeOriginal().isBlank() ? "sem-nome" : item.nomeOriginal();
        return nome + "|" + email;
    }
}
