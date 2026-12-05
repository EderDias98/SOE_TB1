package br.ufes.soe.cripto.config;

/** Nomes dos state stores. Os quatro primeiros são consultados pela API (Interactive Queries). */
public final class NomesStores {

    public static final String ULTIMO_PRECO = "store-ultimo-preco";
    public static final String CANDLES_1M = "store-candles-1m";
    public static final String ZSCORE = "store-zscore";
    public static final String INTERVALOS = "store-intervalos";

    // Stores internos das topologias
    public static final String SPIKE_JANELA = "store-spike-janela-30s";
    public static final String LIMITE_SPIKES = "store-limite-spikes";
    public static final String ESTRESSE_JANELA = "store-estresse-janela-120s";
    public static final String COOLDOWN_ESTRESSE = "store-cooldown-estresse";
    public static final String SESSOES_VOLATILIDADE = "store-sessoes-volatilidade";
    public static final String ZSCORE_JANELA = "store-zscore-janela";
    public static final String PUMP_PENDENTE = "store-pump-pendente";
    public static final String DIVERGENCIA_JANELA = "store-divergencia-janela-10s";

    private NomesStores() {
    }
}
