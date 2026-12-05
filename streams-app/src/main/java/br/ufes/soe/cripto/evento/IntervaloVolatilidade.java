package br.ufes.soe.cripto.evento;

/**
 * Período de alta volatilidade de uma moeda: do primeiro ao último spike de uma sessão
 * (session window com 15 s de inatividade). O timestamp do evento é o fim do intervalo,
 * que é quando ele fica conhecido.
 */
public record IntervaloVolatilidade(String tipoEvento, String moeda, double inicio, double fim,
                                    int qtdSpikes, double maiorVariacaoPct) implements ComTimestamp {

    public static final String TIPO = "INTERVALO_VOLATILIDADE";

    public static IntervaloVolatilidade de(String moeda, double inicio, double fim, int qtdSpikes, double maiorVariacaoPct) {
        return new IntervaloVolatilidade(TIPO, moeda, inicio, fim, qtdSpikes, maiorVariacaoPct);
    }

    @Override
    public double timestamp() {
        return fim;
    }
}
