package br.ufes.soe.cripto.topologia;

import br.ufes.soe.cripto.config.JsonSerdes;
import br.ufes.soe.cripto.config.NomesStores;
import br.ufes.soe.cripto.config.Topicos;
import br.ufes.soe.cripto.dominio.ContagemSessao;
import br.ufes.soe.cripto.dominio.ContagioAllen;
import br.ufes.soe.cripto.dominio.ListaIntervalos;
import br.ufes.soe.cripto.evento.IntervaloVolatilidade;
import br.ufes.soe.cripto.evento.Spike;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.SessionWindows;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.SessionStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Task 03, situação A: contágio de volatilidade com Álgebra de Allen.
 *
 * <pre>
 * eventos-crypto-spikes ─ groupByKey ─ SessionWindow (15 s de inatividade) ─ aggregate(qtd spikes)
 *     ─ suppress(até a sessão fechar) ─ filter(≥ 2 spikes) ─ map(IntervaloVolatilidade) ─► eventos-crypto-intervalos
 *
 * eventos-crypto-intervalos ─┬─ groupByKey ─ aggregate(últimos intervalos) ─► store-intervalos (Gantt)
 *                            ├─ filter(líder)  ─ selectKey(MERCADO) ─┐
 *                            └─ filter(outras) ─ selectKey(MERCADO) ─┴─ join (2 min) ─ Allen ─► eventos-crypto-alertas
 * </pre>
 *
 * O suppress só emite quando o "stream time" da partição passa do fim da sessão. Como spikes são
 * raros, o BatidaSpikes publica batidas periódicas em todas as partições do tópico de spikes.
 */
@Component
public class ContagioAllenTopologia {

    public record Parametros(String lider, Duration inatividade, int minSpikes, Duration proximidade,
                             double epsilonSegundos, int intervalosGuardados) {

        public static final Parametros PADRAO = new Parametros("BTCUSDT", Duration.ofSeconds(15), 2,
                Duration.ofMinutes(2), 1.0, 30);
    }

    private static final Duration GRACE = Duration.ofSeconds(5);

    @Autowired
    public void registrar(StreamsBuilder builder,
                          @Value("${app.contagio.lider:BTCUSDT}") String lider) {
        Parametros p = Parametros.PADRAO;
        construir(builder, new Parametros(lider, p.inatividade(), p.minSpikes(), p.proximidade(),
                p.epsilonSegundos(), p.intervalosGuardados()));
    }

    public static void construir(StreamsBuilder builder, Parametros p) {
        // 1) Intervalos de volatilidade: cada sessão de spikes vira um intervalo [primeiro spike, último spike]
        builder.stream(Topicos.SPIKES, Consumed.with(Serdes.String(), JsonSerdes.SPIKE)
                        .withOffsetResetPolicy(Topology.AutoOffsetReset.LATEST)
                        .withName("fonte-spikes"))
                .filter((moeda, spike) -> spike != null, Named.as("filtra-spikes-nulos"))
                .groupByKey(Grouped.with(Serdes.String(), JsonSerdes.SPIKE))
                .windowedBy(SessionWindows.ofInactivityGapAndGrace(p.inatividade(), GRACE))
                .aggregate(ContagemSessao::vazia,
                        (moeda, spike, sessao) -> sessao.com(spike.variacaoPct()),
                        (moeda, sessaoA, sessaoB) -> sessaoA.mesclar(sessaoB),
                        Named.as("agrega-sessao-volatilidade"),
                        Materialized.<String, ContagemSessao, SessionStore<Bytes, byte[]>>as(NomesStores.SESSOES_VOLATILIDADE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerdes.CONTAGEM_SESSAO))
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()).withName("espera-sessao-fechar"))
                .toStream(Named.as("sessoes-fechadas"))
                .filter((sessao, contagem) -> contagem != null && !Topicos.CHAVE_BATIDA.equals(sessao.key())
                        && contagem.qtdSpikes() >= p.minSpikes(), Named.as("filtra-sessoes-relevantes"))
                .map((sessao, contagem) -> KeyValue.pair(sessao.key(), IntervaloVolatilidade.de(sessao.key(),
                                sessao.window().start() / 1000.0, sessao.window().end() / 1000.0,
                                contagem.qtdSpikes(), contagem.maiorVariacaoPct())),
                        Named.as("mapeia-para-intervalo"))
                .to(Topicos.INTERVALOS, Produced.with(Serdes.String(), JsonSerdes.INTERVALO).withName("publica-intervalos"));

        // 2) Leitura dos intervalos (o timestamp de cada um é o seu fim)
        KStream<String, IntervaloVolatilidade> intervalos = builder.stream(Topicos.INTERVALOS,
                Consumed.with(Serdes.String(), JsonSerdes.INTERVALO)
                        .withOffsetResetPolicy(Topology.AutoOffsetReset.LATEST)
                        .withName("fonte-intervalos"));

        intervalos.groupByKey(Grouped.with(Serdes.String(), JsonSerdes.INTERVALO))
                .aggregate(ListaIntervalos::vazia,
                        (moeda, intervalo, lista) -> lista.com(intervalo, p.intervalosGuardados()),
                        Named.as("agrega-ultimos-intervalos"),
                        Materialized.<String, ListaIntervalos, KeyValueStore<Bytes, byte[]>>as(NomesStores.INTERVALOS)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerdes.LISTA_INTERVALOS));

        // 3) Join líder × demais moedas e classificação pela Álgebra de Allen
        KStream<String, IntervaloVolatilidade> doLider = intervalos
                .filter((moeda, i) -> p.lider().equals(moeda), Named.as("filtra-lider"))
                .selectKey((moeda, i) -> Topicos.CHAVE_MERCADO, Named.as("chave-mercado-lider"));
        KStream<String, IntervaloVolatilidade> dasOutras = intervalos
                .filter((moeda, i) -> !p.lider().equals(moeda), Named.as("filtra-outras-moedas"))
                .selectKey((moeda, i) -> Topicos.CHAVE_MERCADO, Named.as("chave-mercado-outras"));

        doLider.join(dasOutras,
                        (lider, outra) -> ContagioAllen.avaliar(lider, outra, p.epsilonSegundos()),
                        JoinWindows.ofTimeDifferenceAndGrace(p.proximidade(), GRACE),
                        StreamJoined.with(Serdes.String(), JsonSerdes.INTERVALO, JsonSerdes.INTERVALO)
                                .withName("contagio-lider-outras")
                                .withStoreName("contagio-lider-outras"))
                .filter((chave, alerta) -> alerta != null, Named.as("filtra-relacoes-de-interesse"))
                .to(Topicos.ALERTAS, Produced.with(Serdes.String(), JsonSerdes.ALERTA).withName("publica-alerta-contagio"));
    }
}
