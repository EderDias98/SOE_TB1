package br.ufes.soe.cripto.topologia;

import br.ufes.soe.cripto.config.JsonSerdes;
import br.ufes.soe.cripto.config.Topicos;
import br.ufes.soe.cripto.evento.Alerta;
import br.ufes.soe.cripto.evento.PrecoTicker;
import br.ufes.soe.cripto.evento.Spike;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;

import java.util.List;

import static br.ufes.soe.cripto.topologia.SuporteTeste.cotar;
import static org.assertj.core.api.Assertions.assertThat;

class EventoCompostoTopologiaTest {

    private static TopologyTestDriver driver() {
        return SuporteTeste.driver((b, c) -> EventoCompostoTopologia.construir(b, c, EventoCompostoTopologia.Parametros.PADRAO));
    }

    @Test
    void duasMoedasComSpikeGeramUmAlertaDeEstresse() {
        try (TopologyTestDriver driver = driver()) {
            TestInputTopic<String, PrecoTicker> entrada = SuporteTeste.cotacoes(driver);
            var alertas = SuporteTeste.alertas(driver);
            var derivados = driver.createOutputTopic(Topicos.DERIVADOS, Serdes.String().deserializer(), JsonSerdes.ALERTA.deserializer());
            var spikes = driver.createOutputTopic(Topicos.SPIKES, Serdes.String().deserializer(), JsonSerdes.SPIKE.deserializer());

            cotar(entrada, "BTCUSDT", 100.0, 1000);
            cotar(entrada, "ETHUSDT", 50.0, 1000);
            cotar(entrada, "BTCUSDT", 100.1, 1010);  // +0,1% em 10 s → spike
            cotar(entrada, "ETHUSDT", 50.05, 1012);  // +0,1% em 12 s → spike → 2 moedas → estresse

            List<Spike> listaSpikes = spikes.readValuesToList();
            assertThat(listaSpikes).extracting(Spike::moeda).containsExactly("BTCUSDT", "ETHUSDT");

            List<Alerta> lista = alertas.readValuesToList();
            assertThat(lista).hasSize(1);
            assertThat(lista.get(0))
                    .containsEntry("tipo_evento", EventoCompostoTopologia.TIPO_ALERTA)
                    .containsEntry("severidade", "CRITICO")
                    .containsEntry("qtd_moedas_afetadas", 2)
                    .containsEntry("moedas", List.of("BTCUSDT", "ETHUSDT"));

            var derivado = derivados.readKeyValue();
            assertThat(derivado.key).isEqualTo(Topicos.CHAVE_MARKET_STRESS);
            assertThat(derivado.value).containsEntry("nivel_severidade", "CRITICO");
        }
    }

    @Test
    void cooldownEvitaAlertasRepetidos() {
        try (TopologyTestDriver driver = driver()) {
            TestInputTopic<String, PrecoTicker> entrada = SuporteTeste.cotacoes(driver);
            var alertas = SuporteTeste.alertas(driver);

            cotar(entrada, "BTCUSDT", 100.0, 1000);
            cotar(entrada, "ETHUSDT", 50.0, 1000);
            cotar(entrada, "BTCUSDT", 100.1, 1010);
            cotar(entrada, "ETHUSDT", 50.05, 1012);
            // novos spikes 10 s depois: ainda dentro do cooldown de 30 s
            cotar(entrada, "BTCUSDT", 100.3, 1022);
            cotar(entrada, "ETHUSDT", 50.2, 1022);
            // e 40 s depois do primeiro alerta: fora do cooldown → segundo alerta
            cotar(entrada, "BTCUSDT", 100.6, 1052);

            assertThat(alertas.readValuesToList()).hasSize(2);
        }
    }

    @Test
    void umaMoedaSoNaoEhEstresse() {
        try (TopologyTestDriver driver = driver()) {
            TestInputTopic<String, PrecoTicker> entrada = SuporteTeste.cotacoes(driver);
            var alertas = SuporteTeste.alertas(driver);

            cotar(entrada, "BTCUSDT", 100.0, 1000);
            cotar(entrada, "BTCUSDT", 100.5, 1010);
            cotar(entrada, "ETHUSDT", 50.0, 1010);
            cotar(entrada, "ETHUSDT", 50.001, 1020); // variação desprezível

            assertThat(alertas.isEmpty()).isTrue();
        }
    }
}
