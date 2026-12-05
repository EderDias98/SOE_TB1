package br.ufes.soe.cripto.topologia;

import br.ufes.soe.cripto.config.NomesStores;
import br.ufes.soe.cripto.dominio.ResumoZScore;
import br.ufes.soe.cripto.evento.Alerta;
import br.ufes.soe.cripto.evento.PrecoTicker;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.Test;

import java.util.List;

import static br.ufes.soe.cripto.topologia.SuporteTeste.cotar;
import static org.assertj.core.api.Assertions.assertThat;

class PumpDumpEDivergenciaTopologiaTest {

    @Test
    void pumpSeguidoDeDumpGeraAlerta() {
        try (TopologyTestDriver driver = SuporteTeste.driver(
                (b, c) -> PumpDumpTopologia.construir(b, c, PumpDumpTopologia.Parametros.PADRAO))) {
            TestInputTopic<String, PrecoTicker> entrada = SuporteTeste.cotacoes(driver);
            var alertas = SuporteTeste.alertas(driver);

            double t = 1000;
            for (int i = 0; i < 30; i++) {
                cotar(entrada, "DEMOUSDT", i % 2 == 0 ? 100.0 : 100.02, t++); // mercado calmo
            }
            cotar(entrada, "DEMOUSDT", 103.0, t++);     // PUMP: z muito alto
            for (int i = 0; i < 10; i++) {
                cotar(entrada, "DEMOUSDT", 103.0, t++); // preço fica lá em cima
            }
            assertThat(alertas.isEmpty()).isTrue();
            cotar(entrada, "DEMOUSDT", 95.0, t++);      // DUMP: z muito baixo

            List<Alerta> lista = alertas.readValuesToList();
            assertThat(lista).hasSize(1);
            assertThat(lista.get(0))
                    .containsEntry("tipo_evento", "PUMP_AND_DUMP")
                    .containsEntry("severidade", "CRITICO")
                    .containsEntry("preco_pico", 103.0)
                    .containsEntry("preco_vale", 95.0)
                    .containsEntry("relacao_allen", "BEFORE");

            KeyValueStore<String, ResumoZScore> zscore = driver.getKeyValueStore(NomesStores.ZSCORE);
            assertThat(zscore.get("DEMOUSDT").z()).isLessThan(-2.5);
        }
    }

    @Test
    void movimentosOpostosNaMesmaJanelaGeramDivergencia() {
        try (TopologyTestDriver driver = SuporteTeste.driver(
                (b, c) -> DivergenciaTopologia.construir(b, c, DivergenciaTopologia.Parametros.PADRAO))) {
            TestInputTopic<String, PrecoTicker> entrada = SuporteTeste.cotacoes(driver);
            var alertas = SuporteTeste.alertas(driver);

            // janela [1000, 1010): BTC +0,15% e ETH −0,1%
            cotar(entrada, "BTCUSDT", 100.0, 1000);
            cotar(entrada, "ETHUSDT", 50.0, 1000);
            cotar(entrada, "BTCUSDT", 100.15, 1008);
            cotar(entrada, "ETHUSDT", 49.95, 1008);
            assertThat(alertas.isEmpty()).as("a janela ainda não fechou").isTrue();

            // cotações depois do fim + grace fecham a janela
            cotar(entrada, "BTCUSDT", 100.15, 1013);
            cotar(entrada, "ETHUSDT", 49.95, 1013);

            List<Alerta> lista = alertas.readValuesToList();
            assertThat(lista).hasSize(1);
            assertThat(lista.get(0))
                    .containsEntry("tipo_evento", "DIVERGENCIA_BTC_ETH")
                    .containsEntry("relacao_allen", "EQUALS")
                    .containsEntry("severidade", "CRITICO"); // distância de 0,25 p.p. (≥ 0,2)
        }
    }

    @Test
    void movimentosNoMesmoSentidoNaoGeramDivergencia() {
        try (TopologyTestDriver driver = SuporteTeste.driver(
                (b, c) -> DivergenciaTopologia.construir(b, c, DivergenciaTopologia.Parametros.PADRAO))) {
            TestInputTopic<String, PrecoTicker> entrada = SuporteTeste.cotacoes(driver);
            var alertas = SuporteTeste.alertas(driver);

            cotar(entrada, "BTCUSDT", 100.0, 1000);
            cotar(entrada, "ETHUSDT", 50.0, 1000);
            cotar(entrada, "BTCUSDT", 100.1, 1008);
            cotar(entrada, "ETHUSDT", 50.05, 1008);
            cotar(entrada, "BTCUSDT", 100.1, 1013);
            cotar(entrada, "ETHUSDT", 50.05, 1013);

            assertThat(alertas.isEmpty()).isTrue();
        }
    }

    @Test
    void candlesEUltimoPrecoFicamNosStores() {
        try (TopologyTestDriver driver = SuporteTeste.driver((b, c) -> {
            UltimoPrecoTopologia.construir(b, c);
            CandlesTopologia.construir(b, c);
        })) {
            TestInputTopic<String, PrecoTicker> entrada = SuporteTeste.cotacoes(driver);
            cotar(entrada, "BTCUSDT", 100.0, 1200);
            cotar(entrada, "BTCUSDT", 105.0, 1210);
            cotar(entrada, "BTCUSDT", 98.0, 1220);
            cotar(entrada, "BTCUSDT", 101.0, 1230);

            KeyValueStore<String, PrecoTicker> ultimo = driver.getKeyValueStore(NomesStores.ULTIMO_PRECO);
            assertThat(ultimo.get("BTCUSDT").preco()).isEqualTo(101.0);

            var candles = driver.<String, br.ufes.soe.cripto.dominio.Candle>getWindowStore(NomesStores.CANDLES_1M);
            var candle = candles.fetch("BTCUSDT", 1200_000L);
            assertThat(candle.abertura()).isEqualTo(100.0);
            assertThat(candle.maxima()).isEqualTo(105.0);
            assertThat(candle.minima()).isEqualTo(98.0);
            assertThat(candle.fechamento()).isEqualTo(101.0);
        }
    }
}
