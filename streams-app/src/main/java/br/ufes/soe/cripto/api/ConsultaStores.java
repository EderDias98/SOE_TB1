package br.ufes.soe.cripto.api;

import br.ufes.soe.cripto.config.NomesStores;
import br.ufes.soe.cripto.dominio.Candle;
import br.ufes.soe.cripto.dominio.ListaIntervalos;
import br.ufes.soe.cripto.dominio.ResumoZScore;
import br.ufes.soe.cripto.evento.IntervaloVolatilidade;
import br.ufes.soe.cripto.evento.PrecoTicker;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Interactive Queries: lê direto os state stores do Kafka Streams, sem banco de dados.
 * Com uma única instância todos os dados estão aqui. Com várias instâncias seria preciso usar
 * {@code KafkaStreams#queryMetadataForKey} e repassar a consulta à instância dona da chave.
 */
@Component
public class ConsultaStores {

    /** Candle devolvido pela API, com o início da janela (em segundos). */
    public record CandleDto(double inicio, double abertura, double maxima, double minima, double fechamento, int amostras) {
    }

    private final StreamsBuilderFactoryBean fabrica;

    public ConsultaStores(StreamsBuilderFactoryBean fabrica) {
        this.fabrica = fabrica;
    }

    public KafkaStreams.State estado() {
        KafkaStreams streams = fabrica.getKafkaStreams();
        return streams == null ? KafkaStreams.State.NOT_RUNNING : streams.state();
    }

    public List<PrecoTicker> ultimosPrecos() {
        List<PrecoTicker> precos = new ArrayList<>();
        try (KeyValueIterator<String, PrecoTicker> it = this.<PrecoTicker>kv(NomesStores.ULTIMO_PRECO).all()) {
            it.forEachRemaining(kv -> precos.add(kv.value));
        }
        precos.sort(Comparator.comparing(PrecoTicker::moeda));
        return precos;
    }

    public List<ResumoZScore> zscores() {
        List<ResumoZScore> lista = new ArrayList<>();
        try (KeyValueIterator<String, ResumoZScore> it = this.<ResumoZScore>kv(NomesStores.ZSCORE).all()) {
            it.forEachRemaining(kv -> lista.add(kv.value));
        }
        lista.sort(Comparator.comparing(ResumoZScore::moeda));
        return lista;
    }

    public ResumoZScore zscore(String moeda) {
        return this.<ResumoZScore>kv(NomesStores.ZSCORE).get(moeda);
    }

    public List<IntervaloVolatilidade> intervalos(double desde) {
        List<IntervaloVolatilidade> lista = new ArrayList<>();
        try (KeyValueIterator<String, ListaIntervalos> it = this.<ListaIntervalos>kv(NomesStores.INTERVALOS).all()) {
            it.forEachRemaining(kv -> kv.value.itens().stream().filter(i -> i.fim() >= desde).forEach(lista::add));
        }
        lista.sort(Comparator.comparingDouble(IntervaloVolatilidade::inicio));
        return lista;
    }

    public List<CandleDto> candles(String moeda, int minutos) {
        ReadOnlyWindowStore<String, Candle> store = loja(StoreQueryParameters.fromNameAndType(
                NomesStores.CANDLES_1M, QueryableStoreTypes.windowStore()));
        Instant ate = Instant.now();
        Instant desde = ate.minusSeconds(minutos * 60L);
        List<CandleDto> lista = new ArrayList<>();
        try (WindowStoreIterator<Candle> it = store.fetch(moeda, desde, ate)) {
            while (it.hasNext()) {
                KeyValue<Long, Candle> kv = it.next();
                Candle c = kv.value;
                lista.add(new CandleDto(kv.key / 1000.0, c.abertura(), c.maxima(), c.minima(), c.fechamento(), c.amostras()));
            }
        }
        return lista;
    }

    private <V> ReadOnlyKeyValueStore<String, V> kv(String nome) {
        return loja(StoreQueryParameters.fromNameAndType(nome, QueryableStoreTypes.keyValueStore()));
    }

    private <T> T loja(StoreQueryParameters<T> parametros) {
        KafkaStreams streams = fabrica.getKafkaStreams();
        if (streams == null) {
            throw new InvalidStateStoreException("Kafka Streams ainda não iniciou");
        }
        return streams.store(parametros);
    }
}
