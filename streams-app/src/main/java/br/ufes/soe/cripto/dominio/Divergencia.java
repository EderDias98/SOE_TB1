package br.ufes.soe.cripto.dominio;

import br.ufes.soe.cripto.dominio.AllenAlgebra.Relacao;
import br.ufes.soe.cripto.evento.Alerta;

import java.util.List;

/**
 * Regra da situação C: duas moedas normalmente correlacionadas andando em sentidos opostos
 * na mesma janela de tempo (ex.: BTC +0,08% e ETH −0,06% nos mesmos 10 s).
 */
public final class Divergencia {

    public static final String TIPO_ALERTA = "DIVERGENCIA_BTC_ETH";

    private Divergencia() {
    }

    /** Devolve o alerta, ou {@code null} se não houve divergência relevante. */
    public static Alerta avaliar(Variacao a, Variacao b, double limiarPct, double limiarCriticoPct) {
        boolean sentidosOpostos = Math.signum(a.variacaoPct()) * Math.signum(b.variacaoPct()) < 0;
        if (!sentidosOpostos || Math.abs(a.variacaoPct()) < limiarPct || Math.abs(b.variacaoPct()) < limiarPct) {
            return null;
        }
        // as duas variações vêm da mesma janela tumbling: a relação de Allen entre elas é EQUALS
        Relacao relacao = AllenAlgebra.classificar(a.inicio(), a.fim(), b.inicio(), b.fim(), 0.5);
        double distancia = Math.abs(a.variacaoPct() - b.variacaoPct());
        double janela = a.fim() - a.inicio();

        return Alerta.novo(TIPO_ALERTA,
                        distancia >= limiarCriticoPct ? Alerta.Severidade.CRITICO : Alerta.Severidade.ATENCAO,
                        a.fim(), List.of(a.moeda(), b.moeda()),
                        String.format("Divergência: %s %+.3f%% e %s %+.3f%% nos mesmos %.0f s.",
                                a.moeda(), a.variacaoPct(), b.moeda(), b.variacaoPct(), janela))
                .com("variacao_btc_pct", a.variacaoPct())
                .com("variacao_eth_pct", b.variacaoPct())
                .com("par", List.of(a.moeda(), b.moeda()))
                .com("janela_segundos", janela)
                .com("relacao_allen", relacao.name());
    }
}
