package br.ufes.soe.cripto.dominio;

/** Agregado de uma sessão de volatilidade: quantos spikes ela teve e a maior variação (em módulo). */
public record ContagemSessao(int qtdSpikes, double maiorVariacaoPct) {

    public static ContagemSessao vazia() {
        return new ContagemSessao(0, 0);
    }

    public ContagemSessao com(double variacaoPct) {
        return new ContagemSessao(qtdSpikes + 1, Math.max(maiorVariacaoPct, Math.abs(variacaoPct)));
    }

    /** Usado quando duas sessões se fundem porque um spike novo preencheu o intervalo entre elas. */
    public ContagemSessao mesclar(ContagemSessao outra) {
        return new ContagemSessao(qtdSpikes + outra.qtdSpikes, Math.max(maiorVariacaoPct, outra.maiorVariacaoPct));
    }
}
