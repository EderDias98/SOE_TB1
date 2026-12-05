package br.ufes.soe.cripto.topologia;

import br.ufes.soe.cripto.config.JsonSerdes;
import br.ufes.soe.cripto.config.NomesStores;
import br.ufes.soe.cripto.config.Topicos;
import br.ufes.soe.cripto.dominio.DetectorPumpDump;
import br.ufes.soe.cripto.dominio.EstatisticaJanela;
import br.ufes.soe.cripto.dominio.ResumoZScore;
import br.ufes.soe.cripto.evento.Alerta;
import br.ufes.soe.cripto.evento.PrecoTicker;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Task 04, situação B: Pump &amp; Dump.
 *
 * <pre>
 * cotações ─ groupByKey ─ aggregate(janela móvel de 60 s por evento) ─ mapValues(μ, σ, z) ─┬─► store-zscore
 *                                                                                          │
 *        filter(|z| ≥ 2,5) ─ processValues(sequência PUMP → DUMP em até 5 min) ─► eventos-crypto-alertas
 * </pre>
 *
 * O Z-Score usa uma janela "por evento" (a cada cotação, olha os 60 s anteriores), como na etapa 1.
 * As janelas do DSL agrupam por intervalos fixos de tempo e não dariam o z da cotação atual.
 */
@Component
public class PumpDumpTopologia {

    public record Parametros(double janelaZScoreSegundos, int minAmostras, double limiarZ, double janelaPadraoSegundos) {

        public static final Parametros PADRAO = new Parametros(60, 5, 2.5, 300);
    }

    @Autowired
    public void registrar(StreamsBuilder builder, KStream<String, PrecoTicker> cotacoes,
                          @Value("${app.pump-dump.limiar-z:2.5}") double limiarZ) {
        Parametros p = Parametros.PADRAO;
        construir(builder, cotacoes, new Parametros(p.janelaZScoreSegundos(), p.minAmostras(), limiarZ, p.janelaPadraoSegundos()));
    }

    public static void construir(StreamsBuilder builder, KStream<String, PrecoTicker> cotacoes, Parametros p) {
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(NomesStores.PUMP_PENDENTE), Serdes.String(), JsonSerdes.RESUMO_ZSCORE));

        KStream<String, ResumoZScore> zscores = cotacoes
                .groupByKey(Grouped.with(Serdes.String(), JsonSerdes.PRECO))
                .aggregate(EstatisticaJanela::vazia,
                        (moeda, c, janela) -> janela.com(c.timestamp(), c.preco(), p.janelaZScoreSegundos()),
                        Named.as("agrega-janela-zscore"),
                        Materialized.<String, EstatisticaJanela, KeyValueStore<Bytes, byte[]>>as(NomesStores.ZSCORE_JANELA)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerdes.ESTATISTICA))
                .toStream(Named.as("janelas-zscore"))
                .mapValues((moeda, janela) -> janela == null ? null : janela.resumo(moeda, p.minAmostras()),
                        Named.as("calcula-zscore"))
                .filter((moeda, resumo) -> resumo != null, Named.as("filtra-zscore-valido"));

        // tabela consultada pela API (último z de cada moeda)
        zscores.toTable(Named.as("tabela-zscore"),
                Materialized.<String, ResumoZScore, KeyValueStore<Bytes, byte[]>>as(NomesStores.ZSCORE)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(JsonSerdes.RESUMO_ZSCORE));

        zscores.filter((moeda, r) -> Math.abs(r.z()) >= p.limiarZ(), Named.as("filtra-anomalias-z"))
                .processValues(() -> new SequenciaPumpDump(new DetectorPumpDump(p.limiarZ(), p.janelaPadraoSegundos())),
                        Named.as("detecta-sequencia-pump-dump"), NomesStores.PUMP_PENDENTE)
                .to(Topicos.ALERTAS, Produced.with(Serdes.String(), JsonSerdes.ALERTA).withName("publica-alerta-pump-dump"));
    }

    /** Guarda no state store o pump pendente de cada moeda e emite o alerta quando o dump chega. */
    static class SequenciaPumpDump implements FixedKeyProcessor<String, ResumoZScore, Alerta> {
        private final DetectorPumpDump detector;
        private FixedKeyProcessorContext<String, Alerta> contexto;
        private KeyValueStore<String, ResumoZScore> pendentes;

        SequenciaPumpDump(DetectorPumpDump detector) {
            this.detector = detector;
        }

        @Override
        public void init(FixedKeyProcessorContext<String, Alerta> contexto) {
            this.contexto = contexto;
            this.pendentes = contexto.getStateStore(NomesStores.PUMP_PENDENTE);
        }

        @Override
        public void process(FixedKeyRecord<String, ResumoZScore> registro) {
            String moeda = registro.key();
            ResumoZScore anterior = pendentes.get(moeda);
            DetectorPumpDump.Passo passo = detector.processar(anterior, registro.value());
            if (passo.pendente() == null) {
                if (anterior != null) {
                    pendentes.delete(moeda);
                }
            } else if (passo.pendente() != anterior) {
                pendentes.put(moeda, passo.pendente());
            }
            if (passo.alerta() != null) {
                contexto.forward(registro.withValue(passo.alerta()));
            }
        }
    }
}
