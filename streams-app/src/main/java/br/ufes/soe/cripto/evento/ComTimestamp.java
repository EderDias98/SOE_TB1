package br.ufes.soe.cripto.evento;

/** Evento que carrega o próprio instante de ocorrência (em segundos), lido pelo TimestampPayloadExtractor. */
public interface ComTimestamp {

    double timestamp();
}
