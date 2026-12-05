package br.ufes.soe.cripto.dominio;

import br.ufes.soe.cripto.evento.ComTimestamp;

/** Variação de preço de uma moeda numa janela tumbling fechada [inicio, fim). */
public record Variacao(String moeda, double variacaoPct, double inicio, double fim) implements ComTimestamp {

    /** O timestamp do resultado é o fim da janela: as duas moedas da mesma janela têm o mesmo instante. */
    @Override
    public double timestamp() {
        return fim;
    }
}
