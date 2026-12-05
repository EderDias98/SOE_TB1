package br.ufes.soe.cripto.config;

/** Nomes dos tópicos e chaves fixas. Contrato definido em tasks/00-visao-geral.md. */
public final class Topicos {

    public static final String PRIMITIVOS = "eventos-crypto-primitivos";
    public static final String DERIVADOS = "eventos-crypto-derivados";
    public static final String SPIKES = "eventos-crypto-spikes";
    public static final String ALERTAS = "eventos-crypto-alertas";
    public static final String INTERVALOS = "eventos-crypto-intervalos";

    /** Chave única usada quando a regra precisa enxergar todas as moedas juntas. */
    public static final String CHAVE_MERCADO = "MERCADO";
    /** Chave do tópico derivado da etapa 1 (lido pelo consumidor_04 em Python). */
    public static final String CHAVE_MARKET_STRESS = "MARKET_STRESS";
    /** Chave das batidas que mantêm o "stream time" do tópico de spikes andando (ver BatidaSpikes). */
    public static final String CHAVE_BATIDA = "__BATIDA__";

    private Topicos() {
    }
}
