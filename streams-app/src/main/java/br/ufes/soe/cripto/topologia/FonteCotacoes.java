package br.ufes.soe.cripto.topologia;

import br.ufes.soe.cripto.config.JsonSerdes;
import br.ufes.soe.cripto.config.Topicos;
import br.ufes.soe.cripto.evento.PrecoTicker;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Fonte única do tópico primitivo. O Kafka Streams não deixa registrar o mesmo tópico como fonte
 * duas vezes no mesmo StreamsBuilder, então todas as topologias recebem este mesmo KStream.
 */
@Configuration
public class FonteCotacoes {

    @Bean
    public KStream<String, PrecoTicker> cotacoes(StreamsBuilder builder) {
        return criar(builder);
    }

    public static KStream<String, PrecoTicker> criar(StreamsBuilder builder) {
        return builder
                .stream(Topicos.PRIMITIVOS, Consumed.with(Serdes.String(), JsonSerdes.PRECO)
                        .withOffsetResetPolicy(Topology.AutoOffsetReset.LATEST)
                        .withName("fonte-cotacoes"))
                // stateless: descarta mensagens que não são cotações válidas
                .filter((moeda, c) -> moeda != null && c != null && PrecoTicker.TIPO.equals(c.tipoEvento())
                                && c.preco() > 0 && c.timestamp() > 0,
                        Named.as("filtra-cotacoes-validas"));
    }
}
