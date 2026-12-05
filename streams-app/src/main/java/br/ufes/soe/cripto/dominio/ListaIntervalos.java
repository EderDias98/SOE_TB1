package br.ufes.soe.cripto.dominio;

import br.ufes.soe.cripto.evento.IntervaloVolatilidade;

import java.util.ArrayList;
import java.util.List;

/** Últimos intervalos de volatilidade de uma moeda (store-intervalos, usado no Gantt do front). */
public record ListaIntervalos(List<IntervaloVolatilidade> itens) {

    public static ListaIntervalos vazia() {
        return new ListaIntervalos(List.of());
    }

    public ListaIntervalos com(IntervaloVolatilidade intervalo, int maximo) {
        List<IntervaloVolatilidade> novos = new ArrayList<>(itens);
        novos.add(intervalo);
        while (novos.size() > maximo) {
            novos.remove(0);
        }
        return new ListaIntervalos(novos);
    }
}
