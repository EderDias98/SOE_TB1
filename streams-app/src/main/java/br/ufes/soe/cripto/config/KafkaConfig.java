package br.ufes.soe.cripto.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Infraestrutura Kafka da aplicação: liga o Kafka Streams (as propriedades estão no application.yml)
 * e garante os tópicos (mesmos parâmetros do admin_topicos.py; se já existem, nada muda).
 */
@Configuration
@EnableKafkaStreams
public class KafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    private static final String UMA_HORA_MS = String.valueOf(60L * 60 * 1000);
    private static final String UM_DIA_MS = String.valueOf(24L * 60 * 60 * 1000);

    @Bean
    public KafkaAdmin.NewTopics topicos() {
        return new KafkaAdmin.NewTopics(
                topico(Topicos.PRIMITIVOS, UMA_HORA_MS),
                topico(Topicos.DERIVADOS, UM_DIA_MS),
                topico(Topicos.SPIKES, UMA_HORA_MS),
                topico(Topicos.ALERTAS, UM_DIA_MS),
                topico(Topicos.INTERVALOS, UM_DIA_MS));
    }

    private static NewTopic topico(String nome, String retencaoMs) {
        return TopicBuilder.name(nome).partitions(3).replicas(3)
                .config("retention.ms", retencaoMs)
                .config("min.insync.replicas", "2")
                .build();
    }

    /** Se uma thread do Streams cair por exceção inesperada, ela é substituída (o estado volta do changelog). */
    @Bean
    public StreamsBuilderFactoryBeanConfigurer tratamentoDeFalhas() {
        return fabrica -> {
            fabrica.setStreamsUncaughtExceptionHandler(erro -> {
                log.error("Exceção não tratada numa thread do Kafka Streams; substituindo a thread", erro);
                return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
            });
            fabrica.setStateListener((novo, antigo) -> log.info("Kafka Streams: {} -> {}", antigo, novo));
        };
    }
}
