package br.ufes.soe.cripto.evento;

import java.util.LinkedHashMap;
import java.util.List;

/**
 * Alerta publicado em eventos-crypto-alertas. É um mapa (e não um record) porque cada tipo de alerta
 * tem campos próprios além dos comuns; as chaves já estão em snake_case, como no contrato JSON.
 */
public class Alerta extends LinkedHashMap<String, Object> {

    public static final String ORIGEM = "kafka-streams";

    public enum Severidade { INFO, ATENCAO, CRITICO }

    public Alerta() {
        // usado pelo Jackson
    }

    public static Alerta novo(String tipo, Severidade severidade, double timestamp, List<String> moedas, String descricao) {
        Alerta a = new Alerta();
        a.put("tipo_evento", tipo);
        a.put("origem", ORIGEM);
        a.put("severidade", severidade.name());
        a.put("timestamp", timestamp);
        a.put("moedas", moedas);
        a.put("descricao", descricao);
        return a;
    }

    public Alerta com(String campo, Object valor) {
        put(campo, valor);
        return this;
    }

    public String tipo() {
        return (String) get("tipo_evento");
    }

    public String severidade() {
        return (String) get("severidade");
    }
}
