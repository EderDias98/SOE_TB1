package br.ufes.soe.cripto.topologia;

import br.ufes.soe.cripto.config.JsonSerdes;
import br.ufes.soe.cripto.config.Topicos;
import br.ufes.soe.cripto.evento.Alerta;
import br.ufes.soe.cripto.evento.IntervaloVolatilidade;
import br.ufes.soe.cripto.evento.Spike;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ContagioAllenTopologiaTest {

    private static void spike(TestInputTopic<String, Spike> topico, String moeda, double ts) {
        topico.pipeInput(moeda, new Spike(Spike.TIPO, moeda, 0.08, 100, 100.08, 30, ts));
    }

    @Test
    void sessoesSobrepostasGeramAlertaOverlaps() {
        try (TopologyTestDriver driver = SuporteTeste.driver(
                (b, c) -> ContagioAllenTopologia.construir(b, ContagioAllenTopologia.Parametros.PADRAO))) {
            TestInputTopic<String, Spike> spikes = driver.createInputTopic(Topicos.SPIKES,
                    Serdes.String().serializer(), JsonSerdes.SPIKE.serializer());
            var intervalos = driver.createOutputTopic(Topicos.INTERVALOS,
                    Serdes.String().deserializer(), JsonSerdes.INTERVALO.deserializer());
            var alertas = SuporteTeste.alertas(driver);

            // BTC volátil de 1000 a 1020; ETH de 1010 a 1035 (começa depois e termina depois: OVERLAPS)
            for (double t : new double[]{1000, 1005, 1010, 1020}) {
                spike(spikes, "BTCUSDT", t);
            }
            for (double t : new double[]{1010, 1015, 1025, 1035}) {
                spike(spikes, "ETHUSDT", t);
            }
            // spike isolado de outra moeda: sessão com 1 spike só, descartada
            spike(spikes, "SOLUSDT", 1030);

            assertThat(intervalos.isEmpty()).as("sessões ainda abertas não são emitidas").isTrue();

            // batida avança o tempo: as sessões fecham (fim + 15 s de inatividade + 5 s de grace)
            spikes.pipeInput(Topicos.CHAVE_BATIDA, Spike.batida(Topicos.CHAVE_BATIDA, 1100));

            List<IntervaloVolatilidade> lista = intervalos.readValuesToList();
            assertThat(lista).extracting(IntervaloVolatilidade::moeda).containsExactlyInAnyOrder("BTCUSDT", "ETHUSDT");
            IntervaloVolatilidade btc = lista.stream().filter(i -> i.moeda().equals("BTCUSDT")).findFirst().orElseThrow();
            assertThat(btc.inicio()).isEqualTo(1000.0);
            assertThat(btc.fim()).isEqualTo(1020.0);
            assertThat(btc.qtdSpikes()).isEqualTo(4);

            List<Alerta> lista2 = alertas.readValuesToList();
            assertThat(lista2).hasSize(1);
            assertThat(lista2.get(0))
                    .containsEntry("tipo_evento", "CONTAGIO_VOLATILIDADE")
                    .containsEntry("relacao_allen", "OVERLAPS")
                    .containsEntry("lider", "BTCUSDT")
                    .containsEntry("seguidor", "ETHUSDT")
                    .containsEntry("severidade", "ATENCAO");
        }
    }

    @Test
    void intervalosDistantesNaoGeramAlerta() {
        try (TopologyTestDriver driver = SuporteTeste.driver(
                (b, c) -> ContagioAllenTopologia.construir(b, ContagioAllenTopologia.Parametros.PADRAO))) {
            TestInputTopic<String, IntervaloVolatilidade> intervalos = driver.createInputTopic(Topicos.INTERVALOS,
                    Serdes.String().serializer(), JsonSerdes.INTERVALO.serializer());
            var alertas = SuporteTeste.alertas(driver);

            intervalos.pipeInput("BTCUSDT", IntervaloVolatilidade.de("BTCUSDT", 1000, 1020, 3, 0.1));
            intervalos.pipeInput("ETHUSDT", IntervaloVolatilidade.de("ETHUSDT", 1060, 1080, 3, 0.1)); // BEFORE

            assertThat(alertas.isEmpty()).isTrue();
        }
    }
}
