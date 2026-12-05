package br.ufes.soe.cripto.dominio;

/** Candle OHLC de uma janela (abertura = cotação mais antiga, fechamento = mais recente). */
public record Candle(double abertura, double maxima, double minima, double fechamento,
                     double aberturaTs, double fechamentoTs, int amostras) {

    public static final Candle VAZIO = new Candle(0, 0, 0, 0, 0, 0, 0);

    public Candle com(double ts, double preco) {
        if (amostras == 0) {
            return new Candle(preco, preco, preco, preco, ts, ts, 1);
        }
        double ab = abertura, abTs = aberturaTs, fe = fechamento, feTs = fechamentoTs;
        if (ts < abTs) {
            ab = preco;
            abTs = ts;
        }
        if (ts >= feTs) {
            fe = preco;
            feTs = ts;
        }
        return new Candle(ab, Math.max(maxima, preco), Math.min(minima, preco), fe, abTs, feTs, amostras + 1);
    }
}
