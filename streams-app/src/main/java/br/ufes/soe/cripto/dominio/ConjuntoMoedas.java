package br.ufes.soe.cripto.dominio;

import java.util.ArrayList;
import java.util.List;

/** Moedas distintas que tiveram spike numa janela (agregado da correlação de mercado). */
public record ConjuntoMoedas(List<String> moedas) {

    public static ConjuntoMoedas vazio() {
        return new ConjuntoMoedas(List.of());
    }

    public ConjuntoMoedas com(String moeda) {
        if (moedas.contains(moeda)) {
            return this;
        }
        List<String> novas = new ArrayList<>(moedas);
        novas.add(moeda);
        novas.sort(null);
        return new ConjuntoMoedas(novas);
    }

    public int tamanho() {
        return moedas.size();
    }
}
