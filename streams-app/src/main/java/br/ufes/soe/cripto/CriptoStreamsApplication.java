package br.ufes.soe.cripto;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Etapa 2: processamento CEP das cotações com Kafka Streams + API web (REST e WebSocket).
 * As topologias ficam em {@code topologia/}, uma classe por situação de interesse.
 */
@SpringBootApplication
@EnableScheduling
public class CriptoStreamsApplication {

    public static void main(String[] args) {
        SpringApplication.run(CriptoStreamsApplication.class, args);
    }
}
