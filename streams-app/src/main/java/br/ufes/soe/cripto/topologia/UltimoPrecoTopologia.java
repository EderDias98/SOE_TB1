package br.ufes.soe.cripto.topologia;

import br.ufes.soe.cripto.config.JsonSerdes;
import br.ufes.soe.cripto.config.NomesStores;
import br.ufes.soe.cripto.evento.PrecoTicker;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.state.KeyValueStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/** Task 01: tabela com a última cotação de cada moeda (store-ultimo-preco), lida pela API. */
@Component
public class UltimoPrecoTopologia {

    @Autowired
    public void registrar(StreamsBuilder builder, KStream<String, PrecoTicker> cotacoes) {
        construir(builder, cotacoes);
    }

    public static void construir(StreamsBuilder builder, KStream<String, PrecoTicker> cotacoes) {
        cotacoes.toTable(Named.as("tabela-ultimo-preco"),
                Materialized.<String, PrecoTicker, KeyValueStore<Bytes, byte[]>>as(NomesStores.ULTIMO_PRECO)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(JsonSerdes.PRECO));
    }
}
