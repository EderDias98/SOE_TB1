package br.ufes.soe.cripto.dominio;

/**
 * Agregado de janela: primeira e última cotação (pelo tempo do evento). A ordem de chegada
 * não importa, o que é necessário para janelas deslizantes e eventos fora de ordem.
 */
public record PrimeiroUltimo(double primeiroTs, double primeiroPreco, double ultimoTs, double ultimoPreco, int amostras) {

    public static final PrimeiroUltimo VAZIO = new PrimeiroUltimo(0, 0, 0, 0, 0);

    public PrimeiroUltimo com(double ts, double preco) {
        if (amostras == 0) {
            return new PrimeiroUltimo(ts, preco, ts, preco, 1);
        }
        double pTs = primeiroTs, pPreco = primeiroPreco, uTs = ultimoTs, uPreco = ultimoPreco;
        if (ts < pTs) {
            pTs = ts;
            pPreco = preco;
        }
        if (ts >= uTs) {
            uTs = ts;
            uPreco = preco;
        }
        return new PrimeiroUltimo(pTs, pPreco, uTs, uPreco, amostras + 1);
    }

    /** ΔP% = (último − primeiro) / primeiro × 100. */
    public double variacaoPct() {
        return primeiroPreco == 0 ? 0 : (ultimoPreco - primeiroPreco) / primeiroPreco * 100.0;
    }
}
