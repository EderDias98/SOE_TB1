# Task 01: esqueleto do `streams-app` e tópicos novos

**Depende de:** nada. **Bloqueia:** 02, 03, 04, 05, 06. **Faça primeiro e de forma enxuta.**

## Objetivo
Criar uma aplicação Spring Boot com Kafka Streams que já conecte ao cluster, leia `eventos-crypto-primitivos` e mantenha o store `store-ultimo-preco`. As demais tasks só adicionam classes em `topologia/`.

## Passos
1. Gerar o projeto em `streams-app/` pelo Spring Initializr: Maven, Java 21, Spring Boot 3.x, dependências `Spring Web`, `Spring for Apache Kafka` e `WebSocket`. Adicionar no `pom.xml` `org.apache.kafka:kafka-streams` e, para teste, `kafka-streams-test-utils`.
2. Em `application.yml`:
   ```yaml
   spring.kafka:
     bootstrap-servers: localhost:9092,localhost:9093,localhost:9094
     streams:
       application-id: cripto-cep-streams
       properties:
         replication.factor: 3           # tópicos internos (changelog/repartition) com RF=3
         processing.guarantee: exactly_once_v2
         default.timestamp.extractor: br.ufes.soe.cripto.config.TimestampPayloadExtractor
         commit.interval.ms: 1000
   server.port: 8080
   ```
3. `config/StreamsConfig.java`: `@EnableKafkaStreams`. Constantes com os nomes dos tópicos e stores da `00-visao-geral.md`, num único arquivo (`Topicos.java` / `Stores.java`).
4. `config/TimestampPayloadExtractor.java`: lê o campo `timestamp` (em segundos) do JSON e devolve `(long) (timestamp * 1000)`. Se o campo faltar, usa o timestamp do registro.
5. `evento/`: records `PrecoTicker`, `Spike`, `Alerta` (com os campos comuns e um `Map<String,Object> extras`, ou um record por tipo, à escolha) e `IntervaloVolatilidade`. Usar `@JsonProperty` para manter os nomes em snake_case dos contratos.
6. `config/Serdes.java`: `JsonSerde` para cada record (com `ignoreTypeHeaders`, porque o produtor Python não manda headers de tipo).
7. `topologia/UltimoPrecoTopologia.java`: `stream(primitivos)` → `filter(tipo == PRECO_TICKER)` → `toTable(Materialized.as("store-ultimo-preco"))`. Serve de exemplo para as outras tasks.
8. `admin_topicos.py`: adicionar `eventos-crypto-spikes` (1 h), `eventos-crypto-alertas` (24 h) e `eventos-crypto-intervalos` (24 h).
9. Teste `UltimoPrecoTopologiaTest` com `TopologyTestDriver`: envia 2 cotações e confere o valor no store.

## Pronto quando
- `./mvnw spring-boot:run` sobe sem erros com o cluster ligado, e o log mostra o estado `RUNNING`.
- `docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --list` mostra os 5 tópicos.
- O teste passa.

## Cuidados
- Kafka Streams cria tópicos internos com o prefixo `cripto-cep-streams-`. Isso é normal.
- Com `exactly_once_v2` são necessários pelo menos 3 brokers (o cluster já tem 3).
- No Windows, o state dir padrão fica em `%TEMP%\kafka-streams`. Se der erro de lock ao reiniciar, apague a pasta.
