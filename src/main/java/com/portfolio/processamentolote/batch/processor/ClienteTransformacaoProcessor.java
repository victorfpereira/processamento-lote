package com.portfolio.processamentolote.batch.processor;

import com.portfolio.processamentolote.batch.model.ClienteTransformado;
import com.portfolio.processamentolote.batch.model.ClienteValidado;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.stereotype.Component;

import java.util.Locale;

@Component
public class ClienteTransformacaoProcessor implements ItemProcessor<ClienteValidado, ClienteTransformado> {

    @Override
    public ClienteTransformado process(ClienteValidado item) {
        return new ClienteTransformado(
                item.nome(),
                item.nome().toUpperCase(Locale.ROOT),
                item.email().toLowerCase(Locale.ROOT)
        );
    }
}
