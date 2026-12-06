# Sistema de Monitoramento de Criptomoedas Orientado a Eventos

Trabalho da disciplina **Sistemas Orientados a Eventos (SOE / UFES)**. O sistema coleta cotações de criptomoedas em tempo real na API pública da Binance, publica cada cotação como um **evento primitivo** em um cluster **Apache Kafka** (modo KRaft, sem ZooKeeper) e o processa com vários consumidores independentes. Cada consumidor detecta um padrão de mercado diferente. Um processador correlaciona os eventos primitivos e gera um **evento composto** (estresse de mercado), que é publicado em um segundo tópico. Cada consumidor tem um dashboard **Streamlit** próprio.

---

## 1. Visão geral da arquitetura

```
                        ┌──────────────────────────┐
                        │   API REST Binance       │
                        │  /api/v3/ticker/price    │
                        └────────────┬─────────────┘
                                     │ HTTP (em lote, até 100 símbolos)
                        ┌────────────▼─────────────┐
                        │  produtor_01             │
                        │  CryptoCollector +       │
                        │  produtor_crypto.py      │
                        └────────────┬─────────────┘
                                     │ PRECO_TICKER (key = moeda)
 ┌───────────────────────────────────▼────────────────────────────────────┐
 │          Kafka: tópico  eventos-crypto-primitivos  (3 partições, RF=3) │
 └──────┬──────────────────┬──────────────────┬───────────────────┬───────┘
        │                  │                  │                   │
 ┌──────▼──────┐   ┌───────▼──────┐   ┌───────▼──────┐   ┌────────▼───────────┐
 │consumidor_01│   │consumidor_02 │   │consumidor_03 │   │consumidor_e_       │
 │Volatilidade │   │Golden Cross  │   │Z-Score       │   │produtor_01         │
 │(3 workers)  │   │(3 workers)   │   │(3 workers)   │   │Estresse de mercado │
 └──────┬──────┘   └───────┬──────┘   └───────┬──────┘   └────────┬───────────┘
        │ JSON             │ JSON             │ JSON              │ ALERTA_ESTRESSE_DE_MERCADO
        ▼                  ▼                  ▼                   │ (acks=all, idempotente)
 dashboard :8501    dashboard :8502    dashboard :8503            │
                                                                  ▼
 ┌────────────────────────────────────────────────────────────────────────┐
 │          Kafka: tópico  eventos-crypto-derivados   (3 partições, RF=3) │
 └───────────────────────────────────┬────────────────────────────────────┘
                                     │
                              ┌──────▼───────┐
                              │consumidor_04 │──► alertas.json ──► dashboard :8504
                              └──────────────┘
```

### Princípios de projeto

- **Desacoplamento por eventos:** o produtor não conhece os consumidores. Cada consumidor tem seu próprio *consumer group*, então todos recebem **todas** as cotações de forma independente (padrão *publish/subscribe*).
- **Lógica de negócio separada da infraestrutura:** em cada módulo, as regras de detecção ficam em uma classe pura (`Monitor*` / `CalculadorEstresseMercado`), sem dependência do Kafka. O script `consumidor_*.py` cuida só da integração com o broker. Isso facilita testar e reaproveitar as regras.
- **Particionamento por chave:** a chave da mensagem é o símbolo da moeda (ex.: `BTCUSDT`). Com isso, todas as cotações de uma moeda caem sempre na mesma partição, **em ordem**. Cada worker pode então manter sozinho, em memória, a janela temporal das moedas que recebe, sem compartilhar estado.
- **Eventos primitivos × derivados:** cotações brutas (alto volume, retenção de 1 h) ficam separadas dos alertas compostos (baixo volume, maior valor, retenção de 24 h).

---

## 2. Infraestrutura Kafka (`docker-compose.yml`, `admin_topicos.py`)

O cluster roda em **modo KRaft** (Kafka Raft), **sem ZooKeeper**. Os metadados do cluster (tópicos, partições, líderes, ISR, configurações) ficam em um log interno (`__cluster_metadata`) replicado pelo protocolo de consenso **Raft** entre os nós controllers. Os controllers elegem entre si um **controller ativo** (líder do quórum).

| Componente | Detalhes |
|---|---|
| Nós | 3 nós `cp-kafka:7.5.0` (`kafka1`, `kafka2`, `kafka3`) em *combined mode*: cada um é **broker e controller** (`process.roles=broker,controller`) |
| Quórum | `controller.quorum.voters = 1@kafka1:29093, 2@kafka2:29093, 3@kafka3:29093`. Com 3 votantes, o cluster tolera a queda de 1 controller. |
| Cluster ID | Fixo no compose (`CLUSTER_ID`), usado na formatação do storage de cada nó |
| Replicação | `default.replication.factor=3`, `min.insync.replicas=2` |
| Partições padrão | 3 |

Listeners de cada nó:

| Listener | Porta | Uso |
|---|---|---|
| `PLAINTEXT` | 29092 (rede do Docker) | Replicação entre brokers |
| `CONTROLLER` | 29093 (rede do Docker) | Quórum Raft entre os controllers |
| `PLAINTEXT_HOST` | **9092 / 9093 / 9094** (host) | Acesso dos scripts Python via `localhost` |

**Por que KRaft em vez de ZooKeeper?**
- **Menos componentes:** não há um serviço separado (ZooKeeper) para implantar, monitorar e manter consistente com o Kafka.
- **Failover mais rápido:** o controller novo já tem os metadados em memória, porque é seguidor do log Raft. Com ZooKeeper, o novo controller precisava recarregar todo o estado do ZooKeeper.
- **Escalabilidade:** os metadados são propagados como eventos de um log, o que suporta muito mais partições por cluster.
- **É o futuro do Kafka:** o modo ZooKeeper foi descontinuado e **removido no Apache Kafka 4.0**.
- **Coerência com o tema do trabalho:** o próprio Kafka passa a gerenciar seu estado como um log de eventos replicado.

Para inspecionar o quórum: `docker exec kafka1 kafka-metadata-quorum --bootstrap-server kafka1:29092 describe --status`. Ao derrubar o nó líder (`docker stop kafkaN`), um dos outros dois é eleito em poucos segundos, e o sistema continua produzindo e consumindo.

O `admin_topicos.py` cria ou atualiza os tópicos de forma idempotente:

| Tópico | Conteúdo | Partições | RF | Retenção |
|---|---|---|---|---|
| `eventos-crypto-primitivos` | Cotações (`PRECO_TICKER`) | 3 (ou `NUM_PARTICOES`) | 3 | 1 hora |
| `eventos-crypto-derivados` | Alertas compostos | 3 (ou `NUM_PARTICOES`) | 3 | 24 horas |

Se o tópico já existe, o script aplica a configuração com `incremental_alter_configs` e aumenta o número de partições quando necessário. O Kafka não permite reduzir partições. Logo após o `docker compose up`, os brokers podem ainda não estar registrados, por isso o script tenta de novo até 10 vezes.

---

## 3. Componentes

### 3.1 Produtor — `produtor_01/`

| Arquivo | Papel |
|---|---|
| `crypto_collector.py` | Classe `CryptoCollector`: consulta `api.binance.com/api/v3/ticker/price`, normaliza os dados e gera um evento por moeda. Por padrão consulta **em lote** (até 100 símbolos por requisição). Se o lote for recusado, cai para consultas individuais. Em caso de HTTP 429 (rate limit), pausa 10 s. |
| `produtor_crypto.py` | Loop infinito: relê `moedas.json` **a cada ciclo** (a lista de moedas pode ser alterada a quente), publica no tópico primitivo e faz `flush` ao fim de cada ciclo. Intervalo entre ciclos: 0,1 s. |
| `moedas.json` | Lista de pares monitorados (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `XRPUSDT`, `ZECUSDT`). |

Configuração do produtor, ajustada para vazão: `acks=1`, `linger.ms=5`, `batch.size=128KB`, compressão `snappy`.

**Formato do evento primitivo:**
```json
{ "tipo_evento": "PRECO_TICKER", "moeda": "BTCUSDT", "preco": 97123.45, "timestamp": 1792413833.75 }
```

### 3.2 Consumidores de situações simples (01, 02, 03)

Os três seguem a **mesma arquitetura multiprocesso**:

```
 processo principal ──┬── worker-1 (Consumer Kafka) ─┐
                      ├── worker-2 (Consumer Kafka) ─┼─► mp.Queue (alertas) ─► processo principal ─► arquivo .json
                      └── worker-3 (Consumer Kafka) ─┘
                                 └── logs via QueueHandler ─► QueueListener (stdout)
```

- `NUM_WORKERS` processos (padrão 3, um por partição) entram no **mesmo consumer group**. O Kafka divide as partições entre eles, e os callbacks `on_assign`/`on_revoke` registram o rebalanceamento.
- Cada worker tem sua própria instância do `Monitor*`. Isso funciona porque cada moeda está sempre em uma única partição.
- Só o **processo principal** escreve no arquivo JSON lido pelo dashboard, o que evita condições de corrida. Ele guarda as 50 detecções mais recentes e apaga o arquivo ao encerrar.
- Os logs dos workers passam por uma `multiprocessing.Queue` até o processo principal, para não embaralhar a saída.
- Configuração de consumo: `auto.offset.reset=latest` (interessa só o tempo real) e auto-commit.

| Módulo | Consumer group | Regra (classe) | Evento gerado | Dashboard |
|---|---|---|---|---|
| `consumidor_01` | `grupo-sit1-volatilidade` | `MonitorVolatilidadeCurta`: janela móvel de **60 s**. Alerta se \|ΔP%\| entre a cotação mais antiga da janela e a atual for **≥ 0,1%**. | `SPIKE_VOLATILIDADE` (alta/queda brusca) | `:8501` |
| `consumidor_02` | `grupo-sit2-cruzamento-medias` | `MonitorCruzamentoMedias`: média móvel rápida (**10 s**) e lenta (**60 s**). Alerta na transição em que a rápida passa de ABAIXO para ACIMA da lenta (*Golden Cross*). | `GOLDEN_CROSS` | `:8502` |
| `consumidor_03` | `grupo-sit3-zscore` | `MonitorAnomaliaZScore`: média μ e desvio-padrão amostral σ na janela de **60 s** (mínimo de 5 amostras). Alerta se \|Z\| = \|(p − μ)/σ\| **≥ 2,5**. | `ANOMALIA_ZSCORE` (pump/dump anômalo) | `:8503` |

### 3.3 Processador de eventos compostos — `consumidor_e_produtor_01/`

É ao mesmo tempo **consumidor** (tópico primitivo, grupo `grupo-processador-eventos-compostos`) e **produtor** (tópico derivado). A regra fica em `CalculadorEstresseMercado` e tem três etapas:

1. **Spike individual:** para cada moeda, compara o preço atual com o mais antigo de uma janela de **30 s**. Se \|ΔP%\| ≥ **0,05%**, registra o instante do spike.
2. **Correlação:** conta quantas moedas distintas tiveram ao menos um spike nos últimos **120 s**.
3. **Disparo:** se forem **≥ 2 moedas**, emite `ALERTA_ESTRESSE_DE_MERCADO` (severidade `CRITICO`), com **cooldown de 30 s** entre alertas.

Como o alerta derivado é o evento de maior valor, o produtor usa a configuração **mais forte de durabilidade**: `acks=all` + `enable.idempotence=True` + `retries=5`. Com `min.insync.replicas=2`, um alerta só é confirmado depois de gravado em pelo menos 2 brokers.

> Esse processador roda em **um único processo**. Isso é necessário para a regra, porque a correlação é **entre moedas**, e moedas diferentes ficam em partições diferentes. Dividir o processamento em workers por partição fragmentaria o estado global.

**Formato do evento derivado:**
```json
{
  "tipo_evento": "ALERTA_ESTRESSE_DE_MERCADO",
  "nivel_severidade": "CRITICO",
  "timestamp": 1792413857.69,
  "janela_analise_segundos": 120.0,
  "qtd_moedas_afetadas": 4,
  "moedas_afetadas": ["ZECUSDT", "XRPUSDT", "SOLUSDT", "ETHUSDT"],
  "descricao": "Estresse detectado: 4 moedas apresentaram spikes de volatilidade nos últimos 2 minutos."
}
```

### 3.4 Consumidor de alertas — `consumidor_04/`

`consumidor_eventos_compostos.py` assina o tópico derivado (grupo `grupo-salvador-alertas`) com `auto.offset.reset=earliest`, para não perder nenhum alerta retido (24 h). Ele guarda os 50 mais recentes em `alertas.json`, que é exibido em `dashboard_crypto.py` (`:8504`).

### 3.5 Dashboards (Streamlit)

Cada dashboard lê o JSON do consumidor correspondente, que fica na mesma pasta, e se recarrega sozinho a cada 2–3 s (`time.sleep` + `st.rerun()`). O JSON local é a ponte entre o processo consumidor e a interface.

---

## 4. Orquestração — `executar_projeto.py`

O script sobe o sistema inteiro com um único comando:

1. Verifica se o Docker daemon está ativo.
2. Confere se todos os scripts existem.
3. Encerra execuções anteriores dos scripts (`pkill` / `taskkill`).
4. Executa `docker compose up -d --remove-orphans` (ou `docker-compose`, como alternativa). O `--remove-orphans` remove o contêiner `zookeeper` que tenha sobrado de versões anteriores.
5. Aguarda as portas 9092–9094 aceitarem conexões TCP.
6. Executa `admin_topicos.py`.
7. Inicia, como subprocessos, o processador, os consumidores 01–04, o produtor e os 4 dashboards. Os consumidores sobem **antes** do produtor porque usam `offset=latest`.
8. Monitora os subprocessos e avisa quando algum para.

A saída de todos os processos é duplicada no terminal e em **`saida.txt`** (`TeeLogger`). Os subprocessos rodam com `PYTHONUTF8=1`, para que os emojis não quebrem no Windows. O script usa automaticamente o Python de `.venv/`, se ele existir. Com Ctrl+C, encerra tudo e pergunta se deve executar `docker compose down`.

---

## 5. Testes de escalabilidade — `testes/`

| Script | Função |
|---|---|
| `configurar_moedas.py N` | Troca `moedas.json` pelas N moedas USDT de maior volume na Binance (ignorando stablecoins) e guarda um backup em `moedas_original.json`. Para voltar à lista original: `--restaurar`. Como o produtor relê o arquivo a cada ciclo, não é preciso reiniciá-lo. |
| `produtor_carga.py` | Produtor sintético que não depende da Binance. Gera um passeio aleatório de preços para `--moedas` moedas a `--taxa` msg/s, por `--duracao` segundos, e injeta saltos de 1–3% para provocar alertas. |
| `medir_lag.py [intervalo] [grupos...]` | Mede periodicamente o **lag** (mensagens ainda não consumidas) e a vazão de cada consumer group, por partição. Se o lag fica estável perto de zero, os consumidores estão dando conta da carga. |

Para medir o efeito do paralelismo, combine `produtor_carga.py` com `medir_lag.py` variando `NUM_WORKERS` (consumidores) e `NUM_PARTICOES` (tópicos).

---

## 6. Como executar

### Pré-requisitos
- Docker com Docker Compose
- Python 3.10+ (em Python < 3.11 é instalado um pandas 2.x; o pandas 3 exige 3.11+)

### Passos
```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python executar_projeto.py
```

Dashboards:

| URL | Conteúdo |
|---|---|
| http://localhost:8501 | Volatilidade curta (spikes) |
| http://localhost:8502 | Cruzamento de médias (Golden Cross) |
| http://localhost:8503 | Anomalias Z-Score |
| http://localhost:8504 | Estresse de mercado (eventos compostos) |

### Variáveis de ambiente

| Variável | Onde | Padrão | Efeito |
|---|---|---|---|
| `NUM_PARTICOES` | `admin_topicos.py` | 3 | Número de partições dos tópicos (só aumenta). |
| `NUM_WORKERS` | consumidores 01–03 | 3 | Processos consumidores por grupo. Workers acima do número de partições ficam ociosos. |

### Teste de carga (exemplo)
```bash
NUM_PARTICOES=6 python admin_topicos.py
NUM_WORKERS=6 python consumidor_01/consumidor_volatidade.py   # rodar de dentro da pasta consumidor_01
python testes/produtor_carga.py --moedas 200 --taxa 2000 --duracao 60
python testes/medir_lag.py 2
```

---

## 7. Estrutura de diretórios

```
SOE_TB1/
├── docker-compose.yml               # cluster Kafka KRaft (3 nós broker+controller)
├── admin_topicos.py                 # criação/atualização dos tópicos
├── executar_projeto.py              # orquestrador (sobe tudo)
├── requirements.txt                 # confluent-kafka, requests, streamlit, pandas
├── produtor_01/                     # coleta Binance → tópico primitivo
├── consumidor_01/                   # Situação 1: spikes de volatilidade
├── consumidor_02/                   # Situação 2: golden cross
├── consumidor_03/                   # Situação 3: anomalia z-score
├── consumidor_e_produtor_01/        # evento composto: estresse de mercado
├── consumidor_04/                   # consumo e exibição dos alertas derivados
├── testes/                          # ferramentas de carga e medição de lag
└── docs/                            # esta documentação
```

---

## 8. Observações e limitações conhecidas

- **Estado em memória:** as janelas temporais ficam só na RAM. Se um consumidor for reiniciado ou houver rebalanceamento de partições, a janela da moeda reatribuída recomeça vazia. Por alguns segundos, as detecções dessa moeda podem ficar atrasadas.
- **Tempo de evento:** as janelas usam o `timestamp` gerado no produtor, não o horário de chegada. Todas as moedas de um mesmo lote da Binance recebem o mesmo timestamp.
- **Limiares diferentes:** o spike do consumidor 01 usa 0,1% em 60 s, e o spike interno do processador composto usa 0,05% em 30 s. São regras independentes.
- **Garantias de entrega:** o produtor primitivo usa `acks=1`, priorizando vazão. O `min.insync.replicas=2` só tem efeito com `acks=all`, que é usado apenas no produtor de alertas derivados. Os consumidores usam auto-commit, o que dá semântica *at-least-once* aproximada.
- **Comunicação consumidor → dashboard por arquivo:** é simples e suficiente para o trabalho, mas o arquivo é reescrito inteiro a cada alerta. O dashboard pode ler um arquivo em escrita. Nesse caso, ele trata a exceção e mostra a lista vazia naquele ciclo.
- Algumas mensagens dos dashboards citam nomes de scripts ligeiramente diferentes dos reais (ex.: `consumidor_volatilidade.py` em vez de `consumidor_volatidade.py`, `consumidor_alertas.py` em vez de `consumidor_eventos_compostos.py`).

---

# Etapa 2: CEP com Kafka Streams + aplicação web

A etapa 2 mantém o produtor Python e o cluster Kafka da etapa 1 e acrescenta:

- **`streams-app/`**: aplicação Java 21 / Spring Boot com as topologias **Kafka Streams** (o evento composto da etapa 1 e 3 situações novas), uma **API REST** que lê os state stores (*Interactive Queries*) e um **WebSocket** (STOMP) que envia alertas e preços ao vivo.
- **`frontend/`**: front-end React + Vite com cotações ao vivo, gráfico de candles, feed de alertas e a linha do tempo da Álgebra de Allen.
- **`testes/demo.py`**: cenários determinísticos que disparam cada regra, para a apresentação.

O planejamento e os contratos (tópicos, formato dos eventos, stores) estão em [`tasks/`](../tasks/00-visao-geral.md).

## Arquitetura

```
 Binance ─► produtor_01 (Python) ─► eventos-crypto-primitivos
                                          │
            ┌─────────────────────────────┴───────────────────────────────┐
            │ streams-app  (Spring Boot + Kafka Streams, exactly_once_v2) │
            │                                                             │
            │  UltimoPreco ─► store-ultimo-preco        Candles ─► store-candles-1m
            │  EventoComposto ─► eventos-crypto-spikes ─► ContagioAllen ─► eventos-crypto-intervalos
            │        │                                        │                      │
            │        └──────────────► eventos-crypto-alertas ◄┴── PumpDump, Divergencia
            │        └──► eventos-crypto-derivados (dashboard :8504 da etapa 1 continua funcionando)
            │                                                             │
            │  API REST /api/* (Interactive Queries)   WebSocket /ws (STOMP)│
            └──────────────────────────────┬──────────────────────────────┘
                                           │ HTTP / WebSocket (proxy do Vite)
                               frontend React  http://localhost:5173
```

## Topologias

| Classe (`topologia/`) | Situação | Operações da DSL | Saída |
|---|---|---|---|
| `EventoCompostoTopologia` | **Evento composto da etapa 1**: spike individual (\|ΔP%\| ≥ 0,05% em 30 s) e ≥ 2 moedas com spike em 120 s, com cooldown de 30 s | `filter`, `map`, `selectKey`; `SlidingWindows` 30 s, `TimeWindows` hopping 120 s/10 s, `aggregate`, `processValues` com state store (limitador e cooldown) | `eventos-crypto-spikes`, `eventos-crypto-alertas`, `eventos-crypto-derivados` |
| `ContagioAllenTopologia` | **A. Contágio de volatilidade**: cada sessão de spikes vira um intervalo; o intervalo do BTC é comparado aos das outras moedas pela **Álgebra de Allen** (13 relações) | `SessionWindows` (15 s de inatividade), `suppress(untilWindowCloses)`, `join` stream-stream (2 min), `selectKey`, `aggregate` | `eventos-crypto-intervalos`, `eventos-crypto-alertas` |
| `PumpDumpTopologia` | **B. Pump & Dump**: Z-Score ≥ +2,5 seguido de Z-Score ≤ −2,5 na mesma moeda em até 5 min (sequência; relação de Allen `BEFORE`) | `aggregate` (janela móvel por evento de 60 s), `mapValues`, `toTable`, `filter`, `processValues` com store do pump pendente | `eventos-crypto-alertas`, `store-zscore` |
| `DivergenciaTopologia` | **C. Divergência BTC × ETH**: na mesma janela de 10 s, uma sobe e a outra cai (≥ 0,05% cada; relação de Allen `EQUALS` entre as janelas) | `TimeWindows` tumbling 10 s, `suppress`, `repartition`, `join` stream-stream | `eventos-crypto-alertas` |
| `UltimoPrecoTopologia`, `CandlesTopologia` | Dados para a interface | `toTable`; `TimeWindows` tumbling 1 min | `store-ultimo-preco`, `store-candles-1m` |

As regras ficam em classes puras em `dominio/` (`AllenAlgebra`, `ContagioAllen`, `DetectorPumpDump`, `Divergencia`, `EstatisticaJanela`), testadas sem Kafka. As topologias são testadas com `TopologyTestDriver` (`./mvnw test`, 29 testes).

**Interpretação das relações de Allen na situação A** (BTC × outra moeda):

| Relação | Leitura | Severidade |
|---|---|---|
| `MEETS`, `OVERLAPS` | o BTC puxou a outra moeda | ATENCAO |
| `CONTAINS` | contágio sistêmico (a volatilidade da outra moeda ocorreu inteira durante a do BTC) | CRITICO |
| `EQUALS`, `STARTS`, `STARTED_BY`, `FINISHES`, `FINISHED_BY` | movimento simultâneo | CRITICO |
| `DURING`, `OVERLAPPED_BY`, `MET_BY` | a outra moeda se moveu antes (notícia própria?) | INFO |
| `BEFORE`, `AFTER` | eventos isolados | sem alerta |

### Decisões de projeto

- **Tempo de evento:** o `TimestampPayloadExtractor` usa o campo `timestamp` do payload (gerado no produtor), e não o horário de chegada.
- **Fonte única:** o Kafka Streams não permite registrar o mesmo tópico duas vezes, por isso todas as topologias recebem o mesmo `KStream` de cotações (`FonteCotacoes`).
- **Batidas no tópico de spikes:** no Kafka Streams o tempo só avança quando chegam eventos. Como spikes são raros, a session window da situação A poderia demorar minutos para fechar. O `BatidaSpikes` publica a cada 2 s uma "batida" (chave `__BATIDA__`) em cada partição do tópico de spikes; ela avança o tempo e é descartada depois do `suppress`.
- **Sem cache nos stores** (`statestore.cache.max.bytes=0`): cada atualização das agregações segue adiante na hora, o que as regras CEP precisam.
- **`exactly_once_v2`:** cada cotação afeta os stores e os tópicos de saída exatamente uma vez. Os stores têm changelog replicado (RF=3): se a aplicação cair, o estado das janelas é restaurado. **Isso resolve a limitação da etapa 1**, em que as janelas ficavam só na RAM.
- **Estresse em uma partição:** `selectKey("MERCADO")` concentra os spikes numa chave, pelo mesmo motivo do processo único da etapa 1 (o estado é global entre moedas), agora explícito na topologia (tópico de repartition `estresse-mercado`).

## API e WebSocket (`streams-app`, porta 8080)

| Rota | Conteúdo |
|---|---|
| `GET /api/saude` | estado do Kafka Streams (200 quando `RUNNING`) |
| `GET /api/moedas` | última cotação de cada moeda |
| `GET /api/moedas/{m}/candles?minutos=60` | candles OHLC de 1 min |
| `GET /api/moedas/{m}/zscore`, `GET /api/zscore` | μ, σ e Z-Score atuais |
| `GET /api/intervalos?desde=<ts>` | intervalos de volatilidade (Gantt) |
| `GET /api/alertas?limite=100` | alertas recentes |
| WebSocket `/ws` (STOMP) | `/topic/alertas`, `/topic/intervalos`, `/topic/precos` (1 envio/s) |

## Como executar a etapa 2

Pré-requisitos: Docker, Python 3.10+, **Java 21** (ex.: `winget install EclipseAdoptium.Temurin.21.JDK`) e **Node.js 20+**. O Maven não precisa estar instalado: o `mvnw` baixa o Maven na primeira execução.

```bash
python -m venv .venv && .venv\Scripts\activate     # Linux/mac: source .venv/bin/activate
pip install -r requirements.txt

python executar_projeto.py            # produtor real + streams-app + front-end
python executar_projeto.py --demo     # sem o produtor da Binance, para os cenários de demo
python executar_projeto.py --com-etapa1   # inclui também os consumidores/dashboards da etapa 1
python executar_projeto.py --etapa1       # só a etapa 1
```

O Monitor Cripto é aberto automaticamente no navegador em **http://localhost:5173** quando o front-end fica pronto (use `--sem-navegador` para desativar). Para provocar cada alerta (de preferência com `--demo`, e esperando ~1 min entre cenários que usam BTC/ETH):

```bash
python testes/demo.py estresse      # ~20 s
python testes/demo.py pumpdump      # ~30 s
python testes/demo.py divergencia   # ~25 s
python testes/demo.py contagio      # ~110 s (o alerta sai ~20 s depois do último spike)
```

Testes do Kafka Streams: `cd streams-app && ./mvnw test` (Windows: `mvnw.cmd test`).

> **Windows com Smart App Control:** nesta máquina a DLL do `confluent-kafka` foi bloqueada no Python 3.14, mas carrega no Python 3.15. Se aparecer `DLL load failed ... política de Controle de Aplicativo`, recrie a `.venv` com `py -3.15 -m venv .venv`.
