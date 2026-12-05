package com.portfolio.processamentolote;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class ProcessamentoLoteApplication {

    public static void main(String[] args) {
        SpringApplication.run(ProcessamentoLoteApplication.class, args);
    }
}
