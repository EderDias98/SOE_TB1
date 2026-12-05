package br.ufes.soe.cripto.topologia;

import br.ufes.soe.cripto.config.JsonSerdes;
import br.ufes.soe.cripto.config.NomesStores;
import br.ufes.soe.cripto.config.Topicos;
import br.ufes.soe.cripto.dominio.ConjuntoMoedas;
import br.ufes.soe.cripto.dominio.PrimeiroUltimo;
import br.ufes.soe.cripto.evento.Alerta;
import br.ufes.soe.cripto.evento.PrecoTicker;
import br.ufes.soe.cripto.evento.Spike;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.SlidingWindows;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Task 02: o evento composto da etapa 1 (estresse de mercado) reescrito em Kafka Streams.
 *
 * <pre>
 * cotações ─ groupByKey ─ SlidingWindow 30 s ─ aggregate(primeiro/último) ─ filter |ΔP%| ≥ limiar
 *          ─ map(moeda, Spike) ─ processValues(limitador 1 spike / 5 s por moeda) ─┬─► eventos-crypto-spikes
 *                                                                                  │
 *   selectKey(MERCADO) ─ groupByKey (repartition) ─ HoppingWindow 120 s / 10 s ─ aggregate(moedas distintas)
 *          ─ filter(≥ 2 moedas) ─ processValues(cooldown 30 s) ─┬─► eventos-crypto-alertas
 *                                                               └─► eventos-crypto-derivados (dashboard da etapa 1)
 * </pre>
 */
@Component
public class EventoCompostoTopologia {

    public static final String TIPO_ALERTA = "ALERTA_ESTRESSE_DE_MERCADO";

    public record Parametros(Duration janelaSpike, double limiarSpikePct, Duration intervaloMinimoEntreSpikes,
                             Duration janelaEstresse, Duration avancoJanelaEstresse, int minMoedas,
                             Duration cooldown) {

        public static final Parametros PADRAO = new Parametros(Duration.ofSeconds(30), 0.05, Duration.ofSeconds(5),
                Duration.ofSeconds(120), Duration.ofSeconds(10), 2, Duration.ofSeconds(30));
    }

    private static final Duration GRACE = Duration.ofSeconds(5);

    @Autowired
    public void registrar(StreamsBuilder builder, KStream<String, PrecoTicker> cotacoes,
                          @Value("${app.estresse.limiar-spike-pct:0.05}") double limiarSpikePct,
                          @Value("${app.estresse.min-moedas:2}") int minMoedas) {
        Parametros p = Parametros.PADRAO;
        construir(builder, cotacoes, new Parametros(p.janelaSpike(), limiarSpikePct, p.intervaloMinimoEntreSpikes(),
                p.janelaEstresse(), p.avancoJanelaEstresse(), minMoedas, p.cooldown()));
    }

    public static void construir(StreamsBuilder builder, KStream<String, PrecoTicker> cotacoes, Parametros p) {
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(NomesStores.LIMITE_SPIKES), Serdes.String(), Serdes.Long()));
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(NomesStores.COOLDOWN_ESTRESSE), Serdes.String(), Serdes.Long()));

        double janelaSpikeSeg = p.janelaSpike().toMillis() / 1000.0;

        // ETAPA 1: spike individual (stateful, janela deslizante de 30 s por moeda)
        KStream<String, Spike> spikes = cotacoes
                .groupByKey(Grouped.with(Serdes.String(), JsonSerdes.PRECO))
                .windowedBy(SlidingWindows.ofTimeDifferenceAndGrace(p.janelaSpike(), GRACE))
                .aggregate(() -> PrimeiroUltimo.VAZIO,
                        (moeda, cotacao, janela) -> janela.com(cotacao.timestamp(), cotacao.preco()),
                        Named.as("agrega-primeiro-ultimo-30s"),
                        Materialized.<String, PrimeiroUltimo, WindowStore<Bytes, byte[]>>as(NomesStores.SPIKE_JANELA)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerdes.PRIMEIRO_ULTIMO))
                .toStream(Named.as("janelas-spike"))
                .filter((janela, pu) -> pu != null && pu.amostras() >= 2
                        && Math.abs(pu.variacaoPct()) >= p.limiarSpikePct(), Named.as("filtra-variacao-acima-limiar"))
                .map((janela, pu) -> KeyValue.pair(janela.key(), Spike.de(janela.key(), pu, janelaSpikeSeg)),
                        Named.as("mapeia-para-spike"))
                // a janela deslizante emite um resultado por janela afetada: limitamos a 1 spike a cada 5 s por moeda
                .processValues(() -> new LimitadorSpikes(p.intervaloMinimoEntreSpikes()),
                        Named.as("limita-spikes-por-moeda"), NomesStores.LIMITE_SPIKES);

        spikes.to(Topicos.SPIKES, Produced.with(Serdes.String(), JsonSerdes.SPIKE).withName("publica-spikes"));

        // ETAPA 2: correlação entre moedas (todas na mesma chave → mesma partição, como o processo único da etapa 1)
        KStream<String, Alerta> alertas = spikes
                .selectKey((moeda, spike) -> Topicos.CHAVE_MERCADO, Named.as("chave-mercado"))
                .groupByKey(Grouped.with("estresse-mercado", Serdes.String(), JsonSerdes.SPIKE))
                .windowedBy(TimeWindows.ofSizeAndGrace(p.janelaEstresse(), GRACE).advanceBy(p.avancoJanelaEstresse()))
                .aggregate(ConjuntoMoedas::vazio,
                        (chave, spike, conjunto) -> conjunto.com(spike.moeda()),
                        Named.as("agrega-moedas-com-spike-120s"),
                        Materialized.<String, ConjuntoMoedas, WindowStore<Bytes, byte[]>>as(NomesStores.ESTRESSE_JANELA)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerdes.CONJUNTO_MOEDAS))
                .toStream(Named.as("janelas-estresse"))
                .filter((janela, conjunto) -> conjunto != null && conjunto.tamanho() >= p.minMoedas(),
                        Named.as("filtra-min-moedas"))
                .map((janela, conjunto) -> KeyValue.pair(Topicos.CHAVE_MERCADO, conjunto), Named.as("remove-janela-da-chave"))
                // ETAPA 3: disparo com cooldown (a janela hopping emite em todas as janelas sobrepostas)
                .processValues(() -> new CooldownEstresse(p.cooldown(), p.janelaEstresse()),
                        Named.as("cooldown-estresse"), NomesStores.COOLDOWN_ESTRESSE);

        alertas.to(Topicos.ALERTAS, Produced.with(Serdes.String(), JsonSerdes.ALERTA).withName("publica-alerta-estresse"));
        alertas.selectKey((k, v) -> Topicos.CHAVE_MARKET_STRESS, Named.as("chave-market-stress"))
                .to(Topicos.DERIVADOS, Produced.with(Serdes.String(), JsonSerdes.ALERTA).withName("publica-derivado-etapa1"));
    }

    /** Deixa passar no máximo 1 spike por moeda a cada {@code intervaloMinimo} (tempo do evento). */
    static class LimitadorSpikes implements FixedKeyProcessor<String, Spike, Spike> {
        private final long intervaloMinimoMs;
        private FixedKeyProcessorContext<String, Spike> contexto;
        private KeyValueStore<String, Long> ultimoSpike;

        LimitadorSpikes(Duration intervaloMinimo) {
            this.intervaloMinimoMs = intervaloMinimo.toMillis();
        }

        @Override
        public void init(FixedKeyProcessorContext<String, Spike> contexto) {
            this.contexto = contexto;
            this.ultimoSpike = contexto.getStateStore(NomesStores.LIMITE_SPIKES);
        }

        @Override
        public void process(FixedKeyRecord<String, Spike> registro) {
            long ts = (long) (registro.value().timestamp() * 1000);
            Long anterior = ultimoSpike.get(registro.key());
            if (anterior == null || ts - anterior >= intervaloMinimoMs) {
                ultimoSpike.put(registro.key(), ts);
                contexto.forward(registro);
            }
        }
    }

    /** Emite o alerta de estresse se o último foi há mais de {@code cooldown}. */
    static class CooldownEstresse implements FixedKeyProcessor<String, ConjuntoMoedas, Alerta> {
        private final long cooldownMs;
        private final long janelaSegundos;
        private FixedKeyProcessorContext<String, Alerta> contexto;
        private KeyValueStore<String, Long> ultimoAlerta;

        CooldownEstresse(Duration cooldown, Duration janela) {
            this.cooldownMs = cooldown.toMillis();
            this.janelaSegundos = janela.toSeconds();
        }

        @Override
        public void init(FixedKeyProcessorContext<String, Alerta> contexto) {
            this.contexto = contexto;
            this.ultimoAlerta = contexto.getStateStore(NomesStores.COOLDOWN_ESTRESSE);
        }

        @Override
        public void process(FixedKeyRecord<String, ConjuntoMoedas> registro) {
            long ts = registro.timestamp();
            Long anterior = ultimoAlerta.get(registro.key());
            if (anterior != null && ts - anterior < cooldownMs) {
                return;
            }
            ultimoAlerta.put(registro.key(), ts);
            var moedas = registro.value().moedas();
            Alerta alerta = Alerta.novo(TIPO_ALERTA, Alerta.Severidade.CRITICO, ts / 1000.0, moedas,
                            "Estresse detectado: " + moedas.size() + " moedas tiveram spikes de volatilidade nos últimos "
                                    + (janelaSegundos / 60) + " minutos.")
                    .com("janela_analise_segundos", janelaSegundos)
                    .com("qtd_moedas_afetadas", moedas.size())
                    // campos no formato da etapa 1, para o consumidor_04 (Python) exibir o alerta
                    .com("nivel_severidade", "CRITICO")
                    .com("moedas_afetadas", moedas);
            contexto.forward(registro.withValue(alerta));
        }
    }
}
