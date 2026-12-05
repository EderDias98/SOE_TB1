package br.ufes.soe.cripto.config;

import br.ufes.soe.cripto.evento.ComTimestamp;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * Tempo de evento: usa o campo {@code timestamp} do payload (em segundos, gerado no produtor),
 * e não o horário de chegada. Todas as janelas, sessões e joins dependem disso.
 * Para valores sem esse campo, usa o timestamp do próprio registro Kafka.
 */
public class TimestampPayloadExtractor implements TimestampExtractor {

    @Override
    public long extract(ConsumerRecord<Object, Object> registro, long tempoParticao) {
        if (registro.value() instanceof ComTimestamp evento && evento.timestamp() > 0) {
            return (long) (evento.timestamp() * 1000);
        }
        long ts = registro.timestamp();
        return ts >= 0 ? ts : tempoParticao;
    }
}
