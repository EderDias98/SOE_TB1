package br.ufes.soe.cripto.evento;

import br.ufes.soe.cripto.dominio.PrimeiroUltimo;

/**
 * Spike individual de volatilidade (tópico eventos-crypto-spikes). Também representa as "batidas"
 * ({@code tipo_evento = BATIDA}) que mantêm o tempo do tópico andando quando não há spikes.
 */
public record Spike(String tipoEvento, String moeda, double variacaoPct, double precoInicial,
                    double precoAtual, double janelaSegundos, double timestamp) implements ComTimestamp {

    public static final String TIPO = "SPIKE";
    public static final String TIPO_BATIDA = "BATIDA";

    public static Spike de(String moeda, PrimeiroUltimo janela, double janelaSegundos) {
        return new Spike(TIPO, moeda, janela.variacaoPct(), janela.primeiroPreco(), janela.ultimoPreco(),
                janelaSegundos, janela.ultimoTs());
    }

    public static Spike batida(String chave, double timestamp) {
        return new Spike(TIPO_BATIDA, chave, 0, 0, 0, 0, timestamp);
    }
}
