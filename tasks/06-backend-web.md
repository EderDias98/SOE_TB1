# Task 06: backend web (REST, Interactive Queries e WebSocket)

**Depende de:** 01. Os stores vêm de 02–05; até lá, os endpoints devolvem vazio.
**Arquivos:** `api/`, `topologia/CandlesTopologia.java`.
**Requisito do PDF:** "arquitetura Web (back-end e front-end)".

## Endpoints REST (`/api`)

| Método e rota | Fonte | Uso no front |
|---|---|---|
| `GET /api/moedas` | `store-ultimo-preco` (todas as chaves) | tabela de cotações |
| `GET /api/moedas/{m}/candles?minutos=60` | `store-candles-1m` (`fetch` por intervalo de tempo) | gráfico de candles |
| `GET /api/moedas/{m}/zscore` | `store-zscore` | indicador de z |
| `GET /api/intervalos?desde=<ts>` | `store-intervalos` | Gantt de Allen |
| `GET /api/alertas?limite=100` | buffer em memória (ver abaixo) | carga inicial do feed |
| `GET /api/saude` | `KafkaStreams.state()` e metadados dos stores | indicador de status |

**Interactive Queries:** obter o `KafkaStreams` por `StreamsBuilderFactoryBean.getKafkaStreams()` e chamar `store(StoreQueryParameters.fromNameAndType(nome, QueryableStoreTypes.keyValueStore()))`. Com uma só instância não é preciso RPC entre instâncias. **Citar na apresentação** que, com várias instâncias, seria preciso usar `queryMetadataForKey` e encaminhar a consulta para a instância dona da chave.

Enquanto a instância está em `REBALANCING`, a consulta lança `InvalidStateStoreException`. Nesse caso, responda 503 com `Retry-After`.

## Candles (topologia pequena, nesta mesma task)
```
stream(primitivos).filter(PRECO_TICKER).groupByKey()
  .windowedBy(TimeWindows.ofSizeWithNoGrace(1min))     // tumbling
  .aggregate(Candle::new, Candle::adicionar, Materialized.as("store-candles-1m").withRetention(2h))
```

## WebSocket (alertas e preços ao vivo)
- Usar STOMP no endpoint `/ws` (com `spring-boot-starter-websocket` e `SimpMessagingTemplate`), com SockJS liberado para o front.
- Um `@KafkaListener` comum (fora do Streams) em `eventos-crypto-alertas`, grupo `grupo-web-alertas`, com `auto-offset-reset=latest`, que faz:
  - push em `/topic/alertas`;
  - registro num buffer circular (`ArrayDeque` com 200 posições, sincronizado), usado por `GET /api/alertas`.
- Um segundo listener em `eventos-crypto-intervalos` faz push em `/topic/intervalos`.
- Preços ao vivo: a cada 1 s, um `@Scheduled` lê `store-ultimo-preco` e faz push em `/topic/precos`. Isso **limita a taxa** para o front, que não precisa receber 50 mensagens por segundo.

## CORS
Liberar `http://localhost:5173` (o Vite) em `/api/**` e `/ws/**`.

## Pronto quando
- `curl localhost:8080/api/moedas` devolve as moedas com preço.
- Um cliente WebSocket de teste (ou o front) recebe um alerta logo depois que `produtor_carga.py` gera um.
