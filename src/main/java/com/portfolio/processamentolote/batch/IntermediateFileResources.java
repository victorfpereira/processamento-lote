package com.portfolio.processamentolote.batch;

import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.configuration.annotation.JobScope;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.FileSystemResource;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

@Component
@JobScope
public class IntermediateFileResources {

    private final FileSystemResource validatedResource;
    private final FileSystemResource transformedResource;

    public IntermediateFileResources(@Value("#{jobExecution}") JobExecution jobExecution) throws IOException {
        Path baseDir = Path.of(
                System.getProperty("java.io.tmpdir"),
                "proclote-batch",
                String.valueOf(jobExecution.getId())
        );
        Files.createDirectories(baseDir);
        this.validatedResource = new FileSystemResource(baseDir.resolve("validated.csv"));
        this.transformedResource = new FileSystemResource(baseDir.resolve("transformed.csv"));
    }

    public FileSystemResource validatedResource() {
        return validatedResource;
    }

    public FileSystemResource transformedResource() {
        return transformedResource;
    }
}
