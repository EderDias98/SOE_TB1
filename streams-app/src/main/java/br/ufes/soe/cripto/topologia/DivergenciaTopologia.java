package br.ufes.soe.cripto.topologia;

import br.ufes.soe.cripto.config.JsonSerdes;
import br.ufes.soe.cripto.config.NomesStores;
import br.ufes.soe.cripto.config.Topicos;
import br.ufes.soe.cripto.dominio.Divergencia;
import br.ufes.soe.cripto.dominio.PrimeiroUltimo;
import br.ufes.soe.cripto.dominio.Variacao;
import br.ufes.soe.cripto.evento.PrecoTicker;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Task 05, situação C: divergência BTC × ETH.
 *
 * <pre>
 * cotações ─ filter(BTC ou ETH) ─ groupByKey ─ TumblingWindow 10 s ─ aggregate(primeiro/último)
 *     ─ suppress(até a janela fechar) ─ map(chave = início da janela, Variacao) ─ repartition
 *          ├─ filter(BTC) ─┐
 *          └─ filter(ETH) ─┴─ join (mesma janela) ─ filter(sentidos opostos) ─► eventos-crypto-alertas
 * </pre>
 */
@Component
public class DivergenciaTopologia {

    public record Parametros(String moedaA, String moedaB, Duration janela, double limiarPct, double limiarCriticoPct) {

        public static final Parametros PADRAO = new Parametros("BTCUSDT", "ETHUSDT", Duration.ofSeconds(10), 0.05, 0.2);
    }

    private static final Duration GRACE = Duration.ofSeconds(2);

    @Autowired
    public void registrar(StreamsBuilder builder, KStream<String, PrecoTicker> cotacoes,
                          @Value("${app.divergencia.moeda-a:BTCUSDT}") String moedaA,
                          @Value("${app.divergencia.moeda-b:ETHUSDT}") String moedaB,
                          @Value("${app.divergencia.limiar-pct:0.05}") double limiarPct) {
        Parametros p = Parametros.PADRAO;
        construir(builder, cotacoes, new Parametros(moedaA, moedaB, p.janela(), limiarPct, p.limiarCriticoPct()));
    }

    public static void construir(StreamsBuilder builder, KStream<String, PrecoTicker> cotacoes, Parametros p) {
        KStream<String, Variacao> variacoes = cotacoes
                .filter((moeda, c) -> p.moedaA().equals(moeda) || p.moedaB().equals(moeda), Named.as("filtra-par-divergencia"))
                .groupByKey(Grouped.with(Serdes.String(), JsonSerdes.PRECO))
                .windowedBy(TimeWindows.ofSizeAndGrace(p.janela(), GRACE))
                .aggregate(() -> PrimeiroUltimo.VAZIO,
                        (moeda, c, janela) -> janela.com(c.timestamp(), c.preco()),
                        Named.as("agrega-variacao-10s"),
                        Materialized.<String, PrimeiroUltimo, WindowStore<Bytes, byte[]>>as(NomesStores.DIVERGENCIA_JANELA)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerdes.PRIMEIRO_ULTIMO))
                // um único resultado por janela, só quando ela fecha
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()).withName("espera-janela-10s-fechar"))
                .toStream(Named.as("janelas-10s-fechadas"))
                .filter((janela, pu) -> pu != null && pu.amostras() >= 2, Named.as("filtra-janelas-com-amostras"))
                .map((janela, pu) -> KeyValue.pair(Long.toString(janela.window().start()),
                                new Variacao(janela.key(), pu.variacaoPct(),
                                        janela.window().start() / 1000.0, janela.window().end() / 1000.0)),
                        Named.as("chave-inicio-da-janela"))
                // BTC e ETH podem estar em partições diferentes: reparticiona pela chave nova antes do join
                .repartition(Repartitioned.with(Serdes.String(), JsonSerdes.VARIACAO).withName("divergencia-variacoes"));

        KStream<String, Variacao> ladoA = variacoes.filter((k, v) -> p.moedaA().equals(v.moeda()), Named.as("filtra-moeda-a"));
        KStream<String, Variacao> ladoB = variacoes.filter((k, v) -> p.moedaB().equals(v.moeda()), Named.as("filtra-moeda-b"));

        ladoA.join(ladoB,
                        (a, b) -> Divergencia.avaliar(a, b, p.limiarPct(), p.limiarCriticoPct()),
                        JoinWindows.ofTimeDifferenceAndGrace(Duration.ofSeconds(1), p.janela()),
                        StreamJoined.with(Serdes.String(), JsonSerdes.VARIACAO, JsonSerdes.VARIACAO)
                                .withName("divergencia-a-b")
                                .withStoreName("divergencia-a-b"))
                .filter((k, alerta) -> alerta != null, Named.as("filtra-divergencias"))
                .selectKey((k, alerta) -> Topicos.CHAVE_MERCADO, Named.as("chave-mercado-divergencia"))
                .to(Topicos.ALERTAS, Produced.with(Serdes.String(), JsonSerdes.ALERTA).withName("publica-alerta-divergencia"));
    }
}
