package br.ufes.soe.cripto.api;

import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.simp.config.MessageBrokerRegistry;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import org.springframework.web.socket.config.annotation.EnableWebSocketMessageBroker;
import org.springframework.web.socket.config.annotation.StompEndpointRegistry;
import org.springframework.web.socket.config.annotation.WebSocketMessageBrokerConfigurer;

/**
 * WebSocket (STOMP em /ws) e CORS. Destinos publicados: /topic/alertas, /topic/intervalos e /topic/precos.
 * Origens liberadas: o front em desenvolvimento (Vite, porta 5173) e qualquer porta local.
 */
public final class WebConfig {

    private static final String[] ORIGENS = {"http://localhost:*", "http://127.0.0.1:*"};

    private WebConfig() {
    }

    @Configuration
    @EnableWebSocketMessageBroker
    public static class WebSocket implements WebSocketMessageBrokerConfigurer {

        @Override
        public void registerStompEndpoints(StompEndpointRegistry registro) {
            registro.addEndpoint("/ws").setAllowedOriginPatterns(ORIGENS);
        }

        @Override
        public void configureMessageBroker(MessageBrokerRegistry registro) {
            registro.enableSimpleBroker("/topic");
            registro.setApplicationDestinationPrefixes("/app");
        }
    }

    @Configuration
    public static class Cors implements WebMvcConfigurer {

        @Override
        public void addCorsMappings(CorsRegistry registro) {
            registro.addMapping("/api/**").allowedOriginPatterns(ORIGENS).allowedMethods("GET");
        }
    }
}
