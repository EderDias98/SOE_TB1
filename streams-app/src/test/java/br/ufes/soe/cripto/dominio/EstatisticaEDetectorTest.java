package br.ufes.soe.cripto.dominio;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class EstatisticaEDetectorTest {

    @Test
    void calculaMediaDesvioEZ() {
        EstatisticaJanela janela = EstatisticaJanela.vazia();
        double[] precos = {10, 12, 14, 16, 18};
        for (int i = 0; i < precos.length; i++) {
            janela = janela.com(100 + i, precos[i], 60);
        }
        ResumoZScore r = janela.resumo("X", 5);
        assertThat(r.media()).isCloseTo(14.0, within(1e-9));
        assertThat(r.desvio()).isCloseTo(Math.sqrt(10.0), within(1e-9)); // variância amostral = 40/4
        assertThat(r.z()).isCloseTo(4 / Math.sqrt(10.0), within(1e-9));
    }

    @Test
    void descartaCotacoesForaDaJanela() {
        EstatisticaJanela janela = EstatisticaJanela.vazia().com(0, 1, 60).com(30, 2, 60).com(61, 3, 60);
        assertThat(janela.amostras()).extracting(EstatisticaJanela.Amostra::ts).containsExactly(30.0, 61.0);
    }

    @Test
    void semAmostrasSuficientesNaoHaResumo() {
        assertThat(EstatisticaJanela.vazia().com(0, 1, 60).com(1, 2, 60).resumo("X", 5)).isNull();
    }

    @Test
    void pumpSeguidoDeDumpGeraAlerta() {
        DetectorPumpDump detector = new DetectorPumpDump(2.5, 300);
        ResumoZScore pump = new ResumoZScore("X", 110, 100, 3, 3.3, 1000, 30);
        ResumoZScore dump = new ResumoZScore("X", 95, 105, 3, -3.3, 1100, 30);

        DetectorPumpDump.Passo passo1 = detector.processar(null, pump);
        assertThat(passo1.pendente()).isEqualTo(pump);
        assertThat(passo1.alerta()).isNull();

        DetectorPumpDump.Passo passo2 = detector.processar(passo1.pendente(), dump);
        assertThat(passo2.pendente()).isNull();
        assertThat(passo2.alerta()).containsEntry("tipo_evento", "PUMP_AND_DUMP")
                .containsEntry("severidade", "CRITICO") // 95 < 100 (média antes do pump)
                .containsEntry("relacao_allen", "BEFORE");
    }

    @Test
    void dumpDepoisDaJanelaNaoGeraAlerta() {
        DetectorPumpDump detector = new DetectorPumpDump(2.5, 300);
        ResumoZScore pump = new ResumoZScore("X", 110, 100, 3, 3.3, 1000, 30);
        ResumoZScore dump = new ResumoZScore("X", 95, 105, 3, -3.3, 1400, 30);

        DetectorPumpDump.Passo passo = detector.processar(pump, dump);
        assertThat(passo.alerta()).isNull();
        assertThat(passo.pendente()).isNull();
    }
}
