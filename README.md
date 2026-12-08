# Monitor de Criptomoedas com Kafka

Trabalho da disciplina **Sistemas Orientados a Eventos (SOE / UFES)**.

A ideia do trabalho é acompanhar o preço de algumas criptomoedas (BTC, ETH, SOL, BNB, ADA e XRP) em tempo real e avisar quando acontece alguma coisa "estranha" no mercado: uma subida rápida, uma queda forte, várias moedas mexendo ao mesmo tempo etc.

Fizemos o projeto em duas etapas:

- **Etapa 1:** pegamos os preços da API da Binance, mandamos para o Kafka e fizemos consumidores em Python que detectam situações simples. Também criamos o nosso primeiro evento composto, o **estresse de mercado**.
- **Etapa 2:** refizemos a parte de detecção usando o **Kafka Streams**, criamos mais 3 situações de interesse (uma delas usando a **Álgebra de Allen**) e montamos uma **aplicação web** para ver tudo funcionando.

A documentação mais detalhada está em [`docs/README.md`](docs/README.md), e a divisão do trabalho da etapa 2 está na pasta [`tasks/`](tasks/00-visao-geral.md).

---

## O que é um evento composto?

No nosso sistema, cada preço que chega da Binance é um **evento primitivo** (simples). Ele só diz: "o BTC custa X dólares agora".

Sozinho, esse evento não diz muito. O interessante é juntar vários deles e perceber um **padrão**. Quando o sistema junta vários eventos e conclui que algo aconteceu, ele gera um **evento composto** (também chamado de evento complexo). É isso que a técnica de **CEP** (*Complex Event Processing*) faz.

Um exemplo do dia a dia: um único preço subindo não é nada demais. Mas "4 moedas diferentes tiveram uma variação brusca nos últimos 2 minutos" já é uma informação importante, porque pode indicar um pânico geral no mercado.

### Os eventos compostos que fizemos

**1. Estresse de mercado** (veio da etapa 1 e foi refeito na etapa 2)
- Primeiro, para cada moeda, olhamos os últimos 30 segundos. Se o preço variou 0,05% ou mais, isso é um **spike** (pico de volatilidade).
- Depois olhamos os últimos 2 minutos. Se **2 ou mais moedas** tiveram spike nesse tempo, geramos o alerta de **estresse de mercado**.
- Para não gerar o mesmo alerta toda hora, esperamos 30 segundos antes de gerar outro.
- Por que é útil: ajuda a separar um problema de uma moeda só (uma notícia específica) de um problema do mercado todo.

**2. Contágio de volatilidade, com a Álgebra de Allen** (situação A, nova)
- Quando uma moeda fica um tempo tendo vários spikes seguidos, isso vira um **intervalo de volatilidade**: começa no primeiro spike e termina quando a moeda fica 15 segundos sem spike.
- Depois comparamos o intervalo do **BTC** com o intervalo das outras moedas usando a **Álgebra de Allen**, que tem 13 formas de dois intervalos se relacionarem no tempo (um antes do outro, um dentro do outro, um sobrepondo o outro...).
- Exemplo: se o BTC começou a oscilar e, logo depois, o ETH também começou (os dois intervalos se sobrepõem, relação `OVERLAPS`), dizemos que **o BTC "puxou" o ETH**.
- Por que é útil: o BTC costuma liderar o mercado, então dá para ver o "contágio" se espalhando.

**3. Pump & Dump** (situação B, nova)
- Para cada moeda calculamos o **Z-Score** do preço, que mede o quanto o preço atual está longe da média do último minuto.
- Se aparece uma **subida muito fora do normal** (Z-Score ≥ 2,5) e, em até 5 minutos, uma **queda muito fora do normal** (Z-Score ≤ −2,5), geramos o alerta.
- É um padrão de **sequência**: primeiro uma coisa, depois a outra. Na Álgebra de Allen, a subida acontece **antes** (`BEFORE`) da queda.
- Por que é útil: esse é o padrão clássico de manipulação de mercado ("infla e depois vende tudo").

**4. Divergência BTC × ETH** (situação C, nova)
- O BTC e o ETH normalmente andam juntos. Dividimos o tempo em blocos de 10 segundos e comparamos os dois no mesmo bloco.
- Se um **subiu** e o outro **caiu** (cada um pelo menos 0,05%), geramos o alerta.
- Aqui usamos um **join** (cruzamento de dois fluxos de dados). Como os dois blocos de tempo são iguais, a relação de Allen entre eles é `EQUALS`.
- Por que é útil: quando os dois "se separam", normalmente tem alguma notícia sobre uma das moedas.

---

## Arquitetura

```
  API da Binance
        │  (preços a cada ~0,5 s)
        ▼
  Produtor em Python  ──►  Kafka: tópico "eventos-crypto-primitivos"
                                     │
                                     ▼
              ┌───────────────────────────────────────────────┐
              │  streams-app (Java + Kafka Streams)           │
              │                                               │
              │  • estresse de mercado (evento composto)      │
              │  • A: contágio (Allen)                        │
              │  • B: pump & dump                             │
              │  • C: divergência BTC × ETH                   │
              │                                               │
              │  + API REST e WebSocket (porta 8080)          │
              └───────────────────────────────────────────────┘
                        │ alertas vão para o Kafka
                        │ (tópico "eventos-crypto-alertas")
                        ▼
              Site em React (http://localhost:5173)
```

### As partes do sistema

- **Cluster Kafka** (`docker-compose.yml`): 3 brokers rodando no Docker, no modo KRaft (sem ZooKeeper). Cada mensagem é copiada nos 3 brokers, então o sistema continua funcionando se um deles cair.
- **Produtor** (`produtor_01/`): um script em Python que busca os preços na Binance e publica cada preço no Kafka. A chave da mensagem é o nome da moeda, assim todos os preços de uma mesma moeda ficam em ordem.
- **streams-app** (`streams-app/`): aplicação em Java com **Kafka Streams**, onde ficam as regras dos eventos compostos. O Kafka Streams cuida das janelas de tempo, das agregações e dos joins para nós. Ele também guarda o estado das janelas dentro do próprio Kafka, então se a aplicação cair ela volta de onde parou (na etapa 1 isso ficava só na memória e se perdia).
- **API e WebSocket**: ficam dentro do streams-app. A API responde coisas como "qual o último preço de cada moeda", e o WebSocket envia os alertas para o site assim que eles acontecem.
- **Site** (`frontend/`): feito em React. Mostra os preços ao vivo, um gráfico de velas (candles) de 1 minuto, a lista de alertas e uma linha do tempo com os intervalos de volatilidade de cada moeda, onde dá para ver a relação de Allen entre eles.
- **Etapa 1** (`consumidor_01` a `consumidor_04`, `consumidor_e_produtor_01`): os consumidores em Python e os dashboards em Streamlit da primeira etapa continuam no projeto e ainda funcionam.

### Tópicos do Kafka

| Tópico | O que tem |
|---|---|
| `eventos-crypto-primitivos` | os preços que vêm da Binance |
| `eventos-crypto-spikes` | os spikes de cada moeda |
| `eventos-crypto-intervalos` | os intervalos de volatilidade (usados na Álgebra de Allen) |
| `eventos-crypto-alertas` | todos os alertas da etapa 2 (é o que o site mostra) |
| `eventos-crypto-derivados` | alertas de estresse no formato da etapa 1 |

---

## Como rodar

### O que precisa ter instalado

- **Docker Desktop** (para o Kafka)
- **Python** 3.10 ou mais novo
- **Java 21** (no Windows: `winget install EclipseAdoptium.Temurin.21.JDK`)
- **Node.js** 20 ou mais novo

Não precisa instalar o Maven: o script `mvnw` dentro de `streams-app/` baixa ele sozinho na primeira vez.

### Passo a passo

**1.** Abra o Docker Desktop e espere ele iniciar.

**2.** Na pasta do projeto, crie o ambiente do Python e instale as bibliotecas (só precisa fazer isso uma vez):

```bash
python -m venv .venv
.venv\Scripts\activate          # no Linux/Mac: source .venv/bin/activate
pip install -r requirements.txt
```

**3.** Rode o script que sobe tudo:

```bash
python executar_projeto.py
```

Ele sobe o Kafka, cria os tópicos, compila e inicia o streams-app, inicia o site e liga o produtor da Binance. Demora uns 40 segundos. Quando aparecer `SISTEMA EM EXECUÇÃO CONTINUA!`, abra no navegador:

**http://localhost:5173**

**4.** Para parar, aperte **Ctrl+C** no terminal. O script pergunta se você também quer desligar o Kafka.

### Testando os alertas (modo demo)

Com o mercado real, os alertas só aparecem quando o mercado se mexe de verdade, e isso pode demorar. Por isso fizemos um modo de demonstração que gera preços "falsos" para provocar cada alerta.

Suba o sistema **sem** o produtor da Binance:

```bash
python executar_projeto.py --demo
```

E, em outro terminal (com o `.venv` ativado), rode um cenário por vez:

```bash
python testes/demo.py estresse      # 3 moedas sobem juntas          (~20 s)
python testes/demo.py pumpdump      # sobe 3% e depois cai 5%         (~30 s)
python testes/demo.py divergencia   # BTC sobe e ETH cai              (~25 s)
python testes/demo.py contagio      # BTC oscila e depois o ETH       (~2 min)
```

O alerta aparece no site, na lista da direita. Duas dicas:
- Espere **1 minuto** entre os cenários `divergencia` e `contagio`, porque os dois usam BTC e ETH e um pode atrapalhar o outro.
- No `contagio`, o alerta só aparece uns 20 segundos depois que o script diz "calmo de novo". Esse é o tempo para o sistema perceber que o intervalo de volatilidade terminou.

### Outras opções

```bash
python executar_projeto.py --com-etapa1   # etapa 2 + os dashboards da etapa 1 (portas 8501 a 8504)
python executar_projeto.py --etapa1       # só a etapa 1
```

### Rodando os testes

Fizemos testes automáticos das regras com o `TopologyTestDriver` do Kafka Streams. Eles não precisam do Docker:

```bash
cd streams-app
mvnw.cmd test        # no Linux/Mac: ./mvnw test
```

### Problemas que encontramos

- **Windows bloqueando a biblioteca do Kafka:** em um dos computadores, o Windows (Smart App Control) bloqueou a biblioteca `confluent-kafka` no Python 3.14 com o erro `DLL load failed ... política de Controle de Aplicativo`. Resolvemos criando o `.venv` com o Python 3.15: `py -3.15 -m venv .venv`.
- **Começar do zero:** para apagar os dados antigos do Kafka (por exemplo, os preços falsos do modo demo), rode `docker compose down` e apague a pasta `cripto-cep-streams` dentro da pasta temporária do sistema (`%TEMP%` no Windows).

---

## Estrutura das pastas

```
SOE_TB1/
├── docker-compose.yml        # cluster Kafka (3 brokers)
├── admin_topicos.py          # cria os tópicos
├── executar_projeto.py       # sobe tudo com um comando
├── produtor_01/              # pega os preços da Binance
├── streams-app/              # etapa 2: Kafka Streams + API (Java)
├── frontend/                 # etapa 2: site (React)
├── consumidor_01..04/        # etapa 1: consumidores e dashboards (Python)
├── consumidor_e_produtor_01/ # etapa 1: estresse de mercado em Python
├── testes/                   # modo demo e testes de carga
├── tasks/                    # divisão do trabalho da etapa 2
└── docs/                     # documentação detalhada
```
