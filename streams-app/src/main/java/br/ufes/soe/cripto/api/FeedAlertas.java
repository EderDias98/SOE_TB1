package br.ufes.soe.cripto.api;

import br.ufes.soe.cripto.config.Json;
import br.ufes.soe.cripto.config.Topicos;
import br.ufes.soe.cripto.evento.Alerta;
import br.ufes.soe.cripto.evento.IntervaloVolatilidade;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/**
 * Ponte Kafka → navegador. Consome os tópicos de alertas e de intervalos (consumidor comum, fora do
 * Streams) e repassa pelo WebSocket (STOMP). Guarda os últimos alertas para a carga inicial da página.
 *
 * Cada execução usa um consumer group novo lendo desde o início (retenção de 24 h): assim, ao reiniciar,
 * o buffer volta a ter os alertas recentes.
 */
@Component
public class FeedAlertas {

    private static final Logger log = LoggerFactory.getLogger(FeedAlertas.class);
    private static final int MAXIMO = 200;

    private final SimpMessagingTemplate websocket;
    private final ConsultaStores consulta;
    private final Deque<Alerta> recentes = new ArrayDeque<>();

    public FeedAlertas(SimpMessagingTemplate websocket, ConsultaStores consulta) {
        this.websocket = websocket;
        this.consulta = consulta;
    }

    @KafkaListener(topics = Topicos.ALERTAS, groupId = "grupo-web-alertas-#{T(java.util.UUID).randomUUID()}",
            properties = "auto.offset.reset=earliest")
    public void aoReceberAlerta(String json) {
        try {
            Alerta alerta = Json.MAPPER.readValue(json, Alerta.class);
            synchronized (recentes) {
                recentes.addFirst(alerta);
                while (recentes.size() > MAXIMO) {
                    recentes.removeLast();
                }
            }
            log.info("Alerta {} ({}): {}", alerta.tipo(), alerta.severidade(), alerta.get("descricao"));
            websocket.convertAndSend("/topic/alertas", alerta);
        } catch (IOException e) {
            log.warn("Alerta com JSON inválido ignorado: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = Topicos.INTERVALOS, groupId = "grupo-web-intervalos-#{T(java.util.UUID).randomUUID()}",
            properties = "auto.offset.reset=latest")
    public void aoReceberIntervalo(String json) {
        try {
            websocket.convertAndSend("/topic/intervalos", Json.MAPPER.readValue(json, IntervaloVolatilidade.class));
        } catch (IOException e) {
            log.warn("Intervalo com JSON inválido ignorado: {}", e.getMessage());
        }
    }

    /** Preços ao vivo: 1 envio por segundo com o conteúdo do store-ultimo-preco (limita a taxa para o navegador). */
    @Scheduled(fixedRate = 1000, initialDelay = 5000)
    public void publicarPrecos() {
        try {
            websocket.convertAndSend("/topic/precos", consulta.ultimosPrecos());
        } catch (RuntimeException e) {
            // store indisponível (iniciando ou rebalanceando): tenta de novo no próximo segundo
        }
    }

    public List<Alerta> recentes(int limite) {
        synchronized (recentes) {
            return new ArrayList<>(recentes).subList(0, Math.min(limite, recentes.size()));
        }
    }
}
