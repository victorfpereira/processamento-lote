package com.portfolio.processamentolote.batch.processor;

import com.portfolio.processamentolote.batch.model.ClienteValidado;
import com.portfolio.processamentolote.batch.model.CsvRecord;
import jakarta.validation.ValidationException;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.stereotype.Component;

@Component
public class ClienteValidacaoProcessor implements ItemProcessor<CsvRecord, ClienteValidado> {

    @Override
    public ClienteValidado process(CsvRecord item) {
        if (item.nome() == null || item.nome().isBlank()) {
            throw new ValidationException("Nome vazio para e-mail " + item.email());
        }
        if (item.email() == null || item.email().isBlank()) {
            throw new ValidationException("E-mail vazio para nome " + item.nome());
        }

        return new ClienteValidado(item.nome().trim(), item.email().trim());
    }
}
