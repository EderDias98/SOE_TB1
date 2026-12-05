package br.ufes.soe.cripto.topologia;

import br.ufes.soe.cripto.config.JsonSerdes;
import br.ufes.soe.cripto.config.Topicos;
import br.ufes.soe.cripto.config.TimestampPayloadExtractor;
import br.ufes.soe.cripto.evento.Alerta;
import br.ufes.soe.cripto.evento.PrecoTicker;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Properties;
import java.util.function.BiConsumer;

/** Monta um TopologyTestDriver com a mesma configuração relevante do application.yml. */
final class SuporteTeste {

    private SuporteTeste() {
    }

    static TopologyTestDriver driver(BiConsumer<StreamsBuilder, KStream<String, PrecoTicker>> montagem) {
        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, PrecoTicker> cotacoes = FonteCotacoes.criar(builder);
        montagem.accept(builder, cotacoes);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "teste");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG, "target/kafka-streams-teste");
        props.put(StreamsConfig.DEFAULT_TIMESTAMP_EXTRACTOR_CLASS_CONFIG, TimestampPayloadExtractor.class);
        props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        return new TopologyTestDriver(builder.build(), props);
    }

    static TestInputTopic<String, PrecoTicker> cotacoes(TopologyTestDriver driver) {
        return driver.createInputTopic(Topicos.PRIMITIVOS, Serdes.String().serializer(), JsonSerdes.PRECO.serializer());
    }

    static TestOutputTopic<String, Alerta> alertas(TopologyTestDriver driver) {
        return driver.createOutputTopic(Topicos.ALERTAS, Serdes.String().deserializer(), JsonSerdes.ALERTA.deserializer());
    }

    static void cotar(TestInputTopic<String, PrecoTicker> topico, String moeda, double preco, double ts) {
        topico.pipeInput(moeda, PrecoTicker.de(moeda, preco, ts));
    }
}
