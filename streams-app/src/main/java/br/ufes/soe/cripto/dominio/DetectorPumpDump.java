package br.ufes.soe.cripto.dominio;

import br.ufes.soe.cripto.dominio.AllenAlgebra.Relacao;
import br.ufes.soe.cripto.evento.Alerta;

import java.util.List;

/**
 * Regra da situação B (pura, sem Kafka): padrão de sequência PUMP (z ≥ +limiar) seguido de
 * DUMP (z ≤ −limiar) na mesma moeda em até {@code janelaSegundos}. O estado é o pump pendente.
 */
public final class DetectorPumpDump {

    public static final String TIPO_ALERTA = "PUMP_AND_DUMP";

    /** Resultado de um passo: o novo pump pendente (pode ser null) e, se houver, o alerta. */
    public record Passo(ResumoZScore pendente, Alerta alerta) {
    }

    private final double limiarZ;
    private final double janelaSegundos;

    public DetectorPumpDump(double limiarZ, double janelaSegundos) {
        this.limiarZ = limiarZ;
        this.janelaSegundos = janelaSegundos;
    }

    public Passo processar(ResumoZScore pendente, ResumoZScore atual) {
        if (pendente != null && atual.timestamp() - pendente.timestamp() > janelaSegundos) {
            pendente = null; // pump antigo demais: o padrão expirou
        }

        if (atual.z() >= limiarZ) {
            // guarda o pico do pump (o preço mais alto enquanto a anomalia de alta durar)
            if (pendente == null || atual.preco() > pendente.preco()) {
                pendente = atual;
            }
            return new Passo(pendente, null);
        }

        if (atual.z() <= -limiarZ && pendente != null && atual.timestamp() > pendente.timestamp()) {
            return new Passo(null, alerta(pendente, atual));
        }
        return new Passo(pendente, null);
    }

    private Alerta alerta(ResumoZScore pump, ResumoZScore dump) {
        // Pump e dump são eventos pontuais (intervalos de duração zero): a sequência PUMP → DUMP é BEFORE
        Relacao relacao = AllenAlgebra.classificar(pump.timestamp(), pump.timestamp(),
                dump.timestamp(), dump.timestamp(), 0.0);
        // Se o preço voltou para baixo da média anterior ao pump, a alta foi devolvida inteira
        boolean devolveuTudo = dump.preco() <= pump.media();
        double duracao = dump.timestamp() - pump.timestamp();
        double quedaPct = (dump.preco() - pump.preco()) / pump.preco() * 100.0;

        return Alerta.novo(TIPO_ALERTA, devolveuTudo ? Alerta.Severidade.CRITICO : Alerta.Severidade.ATENCAO,
                        dump.timestamp(), List.of(pump.moeda()),
                        String.format("Pump & dump em %s: alta anômala (z=%.2f) seguida de queda anômala (z=%.2f) "
                                + "em %.0f s, %.2f%% desde o pico.", pump.moeda(), pump.z(), dump.z(), duracao, quedaPct))
                .com("z_pump", pump.z())
                .com("z_dump", dump.z())
                .com("ts_pump", pump.timestamp())
                .com("ts_dump", dump.timestamp())
                .com("preco_antes", pump.media())
                .com("preco_pico", pump.preco())
                .com("preco_vale", dump.preco())
                .com("relacao_allen", relacao.name());
    }
}
