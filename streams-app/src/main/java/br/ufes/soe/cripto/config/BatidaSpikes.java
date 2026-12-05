package br.ufes.soe.cripto.config;

import br.ufes.soe.cripto.evento.Spike;
import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Publica uma "batida" a cada 2 s em cada partição do tópico de spikes.
 *
 * No Kafka Streams o tempo só anda quando chegam eventos. A session window da situação A só fecha
 * (e o suppress só emite o intervalo) quando chega um evento posterior ao fim da sessão na mesma
 * partição. Como spikes são raros, sem as batidas um intervalo poderia demorar minutos para sair.
 * As batidas usam a chave __BATIDA__ e são descartadas depois do suppress.
 */
@Component
public class BatidaSpikes {

    private static final Logger log = LoggerFactory.getLogger(BatidaSpikes.class);

    private final KafkaTemplate<String, String> kafka;

    public BatidaSpikes(KafkaTemplate<String, String> kafka) {
        this.kafka = kafka;
    }

    @Scheduled(fixedDelay = 2000, initialDelay = 10000)
    public void bater() {
        try {
            long agora = System.currentTimeMillis();
            String valor = Json.MAPPER.writeValueAsString(Spike.batida(Topicos.CHAVE_BATIDA, agora / 1000.0));
            List<PartitionInfo> particoes = kafka.partitionsFor(Topicos.SPIKES);
            for (PartitionInfo particao : particoes) {
                kafka.send(new ProducerRecord<>(Topicos.SPIKES, particao.partition(), agora, Topicos.CHAVE_BATIDA, valor));
            }
        } catch (JsonProcessingException | RuntimeException e) {
            log.debug("Batida não enviada: {}", e.getMessage());
        }
    }
}
