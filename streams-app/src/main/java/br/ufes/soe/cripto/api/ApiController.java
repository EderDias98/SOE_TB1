package br.ufes.soe.cripto.api;

import br.ufes.soe.cripto.dominio.ResumoZScore;
import br.ufes.soe.cripto.evento.Alerta;
import br.ufes.soe.cripto.evento.IntervaloVolatilidade;
import br.ufes.soe.cripto.evento.PrecoTicker;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** API REST consumida pelo front-end. Os dados vêm dos state stores (Interactive Queries). */
@RestController
@RequestMapping("/api")
public class ApiController {

    private final ConsultaStores consulta;
    private final FeedAlertas feed;

    public ApiController(ConsultaStores consulta, FeedAlertas feed) {
        this.consulta = consulta;
        this.feed = feed;
    }

    @GetMapping("/saude")
    public ResponseEntity<Map<String, Object>> saude() {
        KafkaStreams.State estado = consulta.estado();
        HttpStatus status = estado == KafkaStreams.State.RUNNING ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE;
        return ResponseEntity.status(status).body(Map.of("kafka_streams", estado.name()));
    }

    @GetMapping("/moedas")
    public List<PrecoTicker> moedas() {
        return consulta.ultimosPrecos();
    }

    @GetMapping("/moedas/{moeda}/candles")
    public List<ConsultaStores.CandleDto> candles(@PathVariable String moeda,
                                                  @RequestParam(defaultValue = "60") int minutos) {
        return consulta.candles(moeda.toUpperCase(), Math.min(Math.max(minutos, 1), 120));
    }

    @GetMapping("/moedas/{moeda}/zscore")
    public ResponseEntity<ResumoZScore> zscore(@PathVariable String moeda) {
        ResumoZScore resumo = consulta.zscore(moeda.toUpperCase());
        return resumo == null ? ResponseEntity.notFound().build() : ResponseEntity.ok(resumo);
    }

    @GetMapping("/zscore")
    public List<ResumoZScore> zscores() {
        return consulta.zscores();
    }

    @GetMapping("/intervalos")
    public List<IntervaloVolatilidade> intervalos(@RequestParam(defaultValue = "0") double desde) {
        return consulta.intervalos(desde);
    }

    @GetMapping("/alertas")
    public List<Alerta> alertas(@RequestParam(defaultValue = "100") int limite) {
        return feed.recentes(Math.min(Math.max(limite, 1), 200));
    }

    /** Store ainda não disponível (aplicação iniciando ou rebalanceando partições). */
    @ExceptionHandler(InvalidStateStoreException.class)
    public ResponseEntity<Map<String, String>> storeIndisponivel(InvalidStateStoreException e) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header("Retry-After", "2")
                .body(Map.of("erro", "state store indisponível: " + e.getMessage()));
    }
}
