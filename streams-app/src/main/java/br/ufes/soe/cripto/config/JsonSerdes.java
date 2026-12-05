package br.ufes.soe.cripto.config;

import br.ufes.soe.cripto.dominio.Candle;
import br.ufes.soe.cripto.dominio.ConjuntoMoedas;
import br.ufes.soe.cripto.dominio.ContagemSessao;
import br.ufes.soe.cripto.dominio.EstatisticaJanela;
import br.ufes.soe.cripto.dominio.ListaIntervalos;
import br.ufes.soe.cripto.dominio.PrimeiroUltimo;
import br.ufes.soe.cripto.dominio.ResumoZScore;
import br.ufes.soe.cripto.dominio.Variacao;
import br.ufes.soe.cripto.evento.Alerta;
import br.ufes.soe.cripto.evento.IntervaloVolatilidade;
import br.ufes.soe.cripto.evento.PrecoTicker;
import br.ufes.soe.cripto.evento.Spike;
import com.fasterxml.jackson.databind.JavaType;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;

import java.io.IOException;

/**
 * Serdes JSON dos eventos e agregados. Não usamos o JsonSerde do spring-kafka porque o produtor
 * Python não envia headers de tipo, e assim as topologias ficam sem dependência do Spring
 * (o que facilita os testes com TopologyTestDriver).
 */
public final class JsonSerdes {

    public static final Serde<PrecoTicker> PRECO = de(PrecoTicker.class);
    public static final Serde<Spike> SPIKE = de(Spike.class);
    public static final Serde<IntervaloVolatilidade> INTERVALO = de(IntervaloVolatilidade.class);
    public static final Serde<Alerta> ALERTA = de(Alerta.class);

    public static final Serde<PrimeiroUltimo> PRIMEIRO_ULTIMO = de(PrimeiroUltimo.class);
    public static final Serde<ConjuntoMoedas> CONJUNTO_MOEDAS = de(ConjuntoMoedas.class);
    public static final Serde<ContagemSessao> CONTAGEM_SESSAO = de(ContagemSessao.class);
    public static final Serde<ListaIntervalos> LISTA_INTERVALOS = de(ListaIntervalos.class);
    public static final Serde<EstatisticaJanela> ESTATISTICA = de(EstatisticaJanela.class);
    public static final Serde<ResumoZScore> RESUMO_ZSCORE = de(ResumoZScore.class);
    public static final Serde<Variacao> VARIACAO = de(Variacao.class);
    public static final Serde<Candle> CANDLE = de(Candle.class);

    private JsonSerdes() {
    }

    public static <T> Serde<T> de(Class<T> tipo) {
        JavaType javaType = Json.MAPPER.constructType(tipo);
        Serializer<T> serializer = (topico, dado) -> {
            if (dado == null) {
                return null;
            }
            try {
                return Json.MAPPER.writeValueAsBytes(dado);
            } catch (IOException e) {
                throw new SerializationException("Falha ao serializar " + tipo.getSimpleName(), e);
            }
        };
        Deserializer<T> deserializer = (topico, bytes) -> {
            if (bytes == null) {
                return null;
            }
            try {
                return Json.MAPPER.readValue(bytes, javaType);
            } catch (IOException e) {
                throw new SerializationException("JSON inválido para " + tipo.getSimpleName() + " no tópico " + topico, e);
            }
        };
        return Serdes.serdeFrom(serializer, deserializer);
    }
}
