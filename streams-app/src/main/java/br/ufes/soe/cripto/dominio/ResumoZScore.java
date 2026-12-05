package br.ufes.soe.cripto.dominio;

/** Estatística da última cotação de uma moeda: média μ e desvio σ da janela e o Z-Score do preço atual. */
public record ResumoZScore(String moeda, double preco, double media, double desvio, double z,
                           double timestamp, int amostras) {
}
