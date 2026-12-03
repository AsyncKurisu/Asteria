package dev.asteria.example;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Runnable Spring Starter example with one ordinary echo executor. */
@SpringBootApplication
public class ExampleWorkerApplication {
    public static void main(String[] args) {
        SpringApplication.run(ExampleWorkerApplication.class, args);
    }
}
