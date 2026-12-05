package com.portfolio.processamentolote.batch.processor;

import com.portfolio.processamentolote.batch.model.ClienteTransformado;
import com.portfolio.processamentolote.domain.ClienteProcessado;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.stereotype.Component;

import java.time.OffsetDateTime;

@Component
public class ClienteCargaProcessor implements ItemProcessor<ClienteTransformado, ClienteProcessado> {

    @Override
    public ClienteProcessado process(ClienteTransformado item) {
        ClienteProcessado cliente = new ClienteProcessado();
        cliente.setNomeOriginal(item.nomeOriginal());
        cliente.setNomeNormalizado(item.nomeNormalizado());
        cliente.setEmail(item.email());
        cliente.setProcessadoEm(OffsetDateTime.now());
        return cliente;
    }
}
