package br.ufes.soe.cripto.topologia;

import br.ufes.soe.cripto.config.JsonSerdes;
import br.ufes.soe.cripto.config.NomesStores;
import br.ufes.soe.cripto.dominio.Candle;
import br.ufes.soe.cripto.evento.PrecoTicker;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;

/** Task 06: candles OHLC de 1 minuto (tumbling window), consultados pela API para o gráfico do front. */
@Component
public class CandlesTopologia {

    public static final Duration TAMANHO = Duration.ofMinutes(1);
    public static final Duration RETENCAO = Duration.ofHours(2);

    @Autowired
    public void registrar(StreamsBuilder builder, KStream<String, PrecoTicker> cotacoes) {
        construir(builder, cotacoes);
    }

    public static void construir(StreamsBuilder builder, KStream<String, PrecoTicker> cotacoes) {
        cotacoes.groupByKey(Grouped.with(Serdes.String(), JsonSerdes.PRECO))
                .windowedBy(TimeWindows.ofSizeAndGrace(TAMANHO, Duration.ofSeconds(5)))
                .aggregate(() -> Candle.VAZIO,
                        (moeda, c, candle) -> candle.com(c.timestamp(), c.preco()),
                        Named.as("agrega-candle-1m"),
                        Materialized.<String, Candle, WindowStore<Bytes, byte[]>>as(NomesStores.CANDLES_1M)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerdes.CANDLE)
                                .withRetention(RETENCAO));
    }
}
