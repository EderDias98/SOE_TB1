package br.ufes.soe.cripto.dominio;

import br.ufes.soe.cripto.dominio.AllenAlgebra.Relacao;
import br.ufes.soe.cripto.evento.Alerta;
import br.ufes.soe.cripto.evento.IntervaloVolatilidade;

import java.util.List;

/**
 * Regra da situação A: compara o intervalo de volatilidade do líder (BTC) com o de outra moeda
 * e interpreta a relação de Allen entre eles.
 *
 * <pre>
 *  Relação (líder × outra)                       Leitura                          Severidade
 *  MEETS, OVERLAPS                               líder puxou a outra moeda        ATENCAO
 *  CONTAINS (a outra está DURING o líder)        contágio sistêmico               CRITICO
 *  EQUALS, STARTS, STARTED_BY, FINISHES,
 *  FINISHED_BY                                   movimento simultâneo             CRITICO
 *  DURING, OVERLAPPED_BY, MET_BY                 a outra moeda liderou            INFO
 *  BEFORE, AFTER                                 eventos isolados                 (sem alerta)
 * </pre>
 */
public final class ContagioAllen {

    public static final String TIPO_ALERTA = "CONTAGIO_VOLATILIDADE";

    private ContagioAllen() {
    }

    /** Devolve o alerta, ou {@code null} quando os intervalos não têm relação de interesse. */
    public static Alerta avaliar(IntervaloVolatilidade lider, IntervaloVolatilidade outra, double epsilonSegundos) {
        Relacao relacao = AllenAlgebra.classificar(lider.inicio(), lider.fim(), outra.inicio(), outra.fim(), epsilonSegundos);

        Alerta.Severidade severidade;
        String leitura;
        switch (relacao) {
            case MEETS, OVERLAPS -> {
                severidade = Alerta.Severidade.ATENCAO;
                leitura = lider.moeda() + " puxou " + outra.moeda();
            }
            case CONTAINS -> {
                severidade = Alerta.Severidade.CRITICO;
                leitura = "contágio sistêmico: a volatilidade de " + outra.moeda()
                        + " ocorreu inteira durante a de " + lider.moeda();
            }
            case EQUALS, STARTS, STARTED_BY, FINISHES, FINISHED_BY -> {
                severidade = Alerta.Severidade.CRITICO;
                leitura = "movimento simultâneo de " + lider.moeda() + " e " + outra.moeda();
            }
            case DURING, OVERLAPPED_BY, MET_BY -> {
                severidade = Alerta.Severidade.INFO;
                leitura = outra.moeda() + " se moveu antes de " + lider.moeda() + " (notícia própria?)";
            }
            default -> {
                return null; // BEFORE / AFTER: intervalos disjuntos, sem relação causal aparente
            }
        }

        double ts = Math.max(lider.fim(), outra.fim());
        return Alerta.novo(TIPO_ALERTA, severidade, ts, List.of(lider.moeda(), outra.moeda()),
                        "Allen " + relacao + ": " + leitura + ".")
                .com("lider", lider.moeda())
                .com("seguidor", outra.moeda())
                .com("relacao_allen", relacao.name())
                .com("intervalo_lider", List.of(lider.inicio(), lider.fim()))
                .com("intervalo_seguidor", List.of(outra.inicio(), outra.fim()));
    }
}
