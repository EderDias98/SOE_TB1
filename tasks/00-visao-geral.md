# Etapa 2: visão geral e contratos comuns

Entrega: **07/12/2026**, com apresentação em aula. Especificação: `Projeto2.pdf`.

Este arquivo fixa o que todas as tasks compartilham: pastas, tópicos e formato dos eventos. Com isso, cada task pode ser feita em separado sem quebrar as outras. **Para mudar um contrato, altere primeiro este arquivo e avise o grupo.**

## Status (05/12/2026)

Todas as tasks foram implementadas e testadas ponta a ponta. Detalhes em `docs/README.md` (seção "Etapa 2").

| Task | Status | Observações |
|---|---|---|
| 01 | ✅ | O `streams-app` também cria os tópicos (via `KafkaAdmin`), além do `admin_topicos.py`. |
| 02 | ✅ | O alerta vai também para `eventos-crypto-derivados`, então o dashboard :8504 da etapa 1 continua exibindo. |
| 03 | ✅ | Inclui `BatidaSpikes`, que faz as sessões fecharem mesmo sem spikes novos. A tabela final de relações → severidade está no `docs/README.md`. |
| 04 | ✅ | Pump e dump tratados como eventos pontuais: a relação de Allen é `BEFORE`. |
| 05 | ✅ | — |
| 06 | ✅ | — |
| 07 | ✅ | O modo mock (`VITE_USAR_MOCK`) **não** foi feito: o front usa direto o backend. |
| 08 | ✅ | `executar_projeto.py` (`--demo`, `--com-etapa1`, `--etapa1`) e `testes/demo.py`. Os slides ainda precisam ser feitos. |

## Arquitetura

```
Produtor Python (produtor_01, sem mudanças) ─► eventos-crypto-primitivos
                                                   │
                     streams-app/  (Spring Boot + Kafka Streams, Java 21)
                     ├─ topologia/EventoCompostoTopologia   (task 02)
                     ├─ topologia/ContagioAllenTopologia    (task 03, situação A)
                     ├─ topologia/PumpDumpTopologia         (task 04, situação B)
                     ├─ topologia/DivergenciaTopologia      (task 05, situação C)
                     └─ api/  REST + Interactive Queries + WebSocket   (task 06)
                                                   │  HTTP / WebSocket
                     frontend/  (React + Vite)                         (task 07)
```

Os consumidores Python da etapa 1 continuam funcionando. Eles só passam a ser opcionais no `executar_projeto.py` (task 08).

## Tasks e dependências

| Task | Arquivo | Depende de | Pode rodar em paralelo com |
|---|---|---|---|
| 01 | Esqueleto do `streams-app` e tópicos novos | — | 07 (com dados mockados) |
| 02 | Evento composto (estresse de mercado) em Streams | 01 | 04, 05, 06, 07 |
| 03 | Situação A: contágio de volatilidade (Allen) | 01, e o tópico de spikes da 02 | 04, 05 |
| 04 | Situação B: Pump & Dump | 01 | 02, 03, 05 |
| 05 | Situação C: divergência BTC × ETH | 01 | 02, 03, 04 |
| 06 | Backend web: REST, Interactive Queries e WebSocket | 01 (os stores vêm de 02 a 05) | 02–05, 07 |
| 07 | Front-end React | contratos deste arquivo (pode começar com mock) | todas |
| 08 | Integração, orquestração, documentação e slides | todas | — |

Ordem recomendada para 2 dias: **01 → (02 ∥ 04 ∥ 05 ∥ 07) → 03 → 06 → 08**.

## Convenções do `streams-app`

- Java 21, Spring Boot 3.x, `spring-kafka` e `kafka-streams`. Usar Maven com wrapper (`./mvnw`).
- Pacote base: `br.ufes.soe.cripto`.
- Cada situação fica em **uma classe própria** em `topologia/`, anotada com `@Component`, com um método `@Autowired void construir(StreamsBuilder builder)`. Assim cada pessoa mexe só no seu arquivo e não há conflito de merge.
- Lógica pura (cálculos, classificação de Allen) fica em `dominio/`, sem dependência de Kafka, e tem teste unitário. É o mesmo princípio da etapa 1 (`Monitor*`).
- Testes de topologia usam `TopologyTestDriver` (`kafka-streams-test-utils`), sem precisar de cluster.
- Serdes: JSON via `JsonSerde<T>` do spring-kafka, com records Java em `evento/`.
- **Tempo de evento:** usar o `timestamp` do payload, que vem em **segundos** com fração, via `TimestampExtractor` próprio (task 01). Nunca usar o horário de chegada.
- Nomes de state stores fixos (tabela abaixo), porque a task 06 consulta esses stores por nome.

## Tópicos

| Tópico | Chave | Valor | Produzido por | Retenção |
|---|---|---|---|---|
| `eventos-crypto-primitivos` | moeda | `PRECO_TICKER` | produtor Python (já existe) | 1 h |
| `eventos-crypto-derivados` | `MARKET_STRESS` | `ALERTA_ESTRESSE_DE_MERCADO` | Python (etapa 1) **e** task 02 | 24 h |
| `eventos-crypto-spikes` | moeda | `SPIKE` | task 02 | 1 h |
| `eventos-crypto-alertas` | moeda ou `MERCADO` | qualquer alerta da etapa 2 (com `tipo_evento` e `origem`) | tasks 02–05 | 24 h |
| `eventos-crypto-intervalos` | moeda | `INTERVALO_VOLATILIDADE` | task 03 | 24 h |

Todos com 3 partições, RF=3 e `min.insync.replicas=2`. Os tópicos novos são criados pela task 01 no `admin_topicos.py`.

**Para o front-end, existe um único tópico de alertas (`eventos-crypto-alertas`).** A task 06 consome esse tópico e repassa tudo pelo WebSocket. Assim o front não precisa saber de onde cada alerta veio.

> Para não confundir a etapa 1 com a etapa 2 nos dados, o alerta de estresse da task 02 usa `"origem": "kafka-streams"`. Os alertas Python não têm esse campo.

## Formato dos eventos (JSON)

Campos comuns a **todo alerta** publicado em `eventos-crypto-alertas`:

```json
{ "tipo_evento": "...", "origem": "kafka-streams", "severidade": "INFO|ATENCAO|CRITICO",
  "timestamp": 1792413857.69, "moedas": ["BTCUSDT"], "descricao": "texto curto em português" }
```

Campos específicos de cada tipo (eles se somam aos comuns):

```jsonc
// SPIKE (tópico de spikes, task 02; não é alerta)
{ "tipo_evento": "SPIKE", "moeda": "BTCUSDT", "variacao_pct": 0.07,
  "preco_inicial": 97000.1, "preco_atual": 97068.0, "janela_segundos": 30, "timestamp": 1792413857.69 }

// ALERTA_ESTRESSE_DE_MERCADO (task 02)
{ "janela_analise_segundos": 120, "qtd_moedas_afetadas": 3 }

// INTERVALO_VOLATILIDADE (tópico de intervalos, task 03; não é alerta)
{ "tipo_evento": "INTERVALO_VOLATILIDADE", "moeda": "ETHUSDT", "inicio": 1792413800.0,
  "fim": 1792413845.0, "qtd_spikes": 7 }

// CONTAGIO_VOLATILIDADE (task 03)
{ "lider": "BTCUSDT", "seguidor": "ETHUSDT", "relacao_allen": "OVERLAPS",
  "intervalo_lider": [1792413790.0, 1792413830.0], "intervalo_seguidor": [1792413800.0, 1792413845.0] }

// PUMP_AND_DUMP (task 04)
{ "z_pump": 2.9, "z_dump": -2.7, "ts_pump": 1792413700.0, "ts_dump": 1792413790.0,
  "preco_pico": 1.234, "preco_vale": 1.180, "relacao_allen": "BEFORE" }

// DIVERGENCIA_BTC_ETH (task 05)
{ "variacao_btc_pct": 0.08, "variacao_eth_pct": -0.06, "janela_segundos": 10 }
```

## State stores (consultados pela task 06)

| Nome | Tipo | Conteúdo | Criado por |
|---|---|---|---|
| `store-ultimo-preco` | KeyValue `moeda → {preco, timestamp}` | última cotação de cada moeda | 01 |
| `store-candles-1m` | Window `moeda → {abertura, maxima, minima, fechamento}` | candles OHLC de 1 min | 06 |
| `store-zscore` | KeyValue `moeda → {media, desvio, z, timestamp}` | estatísticas de Z-Score mais recentes | 04 |
| `store-intervalos` | KeyValue `moeda → lista de intervalos recentes` | para o Gantt de Allen | 03 |

## Definição de pronto (vale para todas as tasks)

- O código compila com `./mvnw verify` (ou `npm run build` no front).
- Há pelo menos um teste: com `TopologyTestDriver` para as topologias, ou teste unitário para o `dominio/`.
- É possível provocar o alerta de propósito com `testes/produtor_carga.py` ou com um script de cenário da própria task.
- Uma seção da task foi escrita em `docs/README.md` (a 08 consolida tudo).
