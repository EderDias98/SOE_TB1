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
