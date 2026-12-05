package br.ufes.soe.cripto.evento;

/** Evento primitivo publicado pelo produtor Python (produtor_01). */
public record PrecoTicker(String tipoEvento, String moeda, double preco, double timestamp) implements ComTimestamp {

    public static final String TIPO = "PRECO_TICKER";

    public static PrecoTicker de(String moeda, double preco, double timestamp) {
        return new PrecoTicker(TIPO, moeda, preco, timestamp);
    }
}
