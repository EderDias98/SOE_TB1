# Task 05: Situação C, divergência BTC × ETH

**Depende de:** 01. **Arquivo:** `topologia/DivergenciaTopologia.java`.
**Requisito do PDF:** situação de interesse nova, com **join** entre streams e **janela temporal** (tumbling).

## Ideia
BTC e ETH costumam andar juntos. Se, na mesma janela de **10 s**, um sobe mais que **+0,05%** e o outro cai mais que **−0,05%**, a correlação quebrou. Isso pode indicar uma notícia específica de uma das moedas ou uma rotação de capital. A relação de Allen entre as duas janelas é `EQUALS` (mesma janela tumbling), e esse é o ponto para citar Allen nesta situação.

## Passos
1. **Variação por janela (stateful e janelado):**
   ```
   variacao = stream(primitivos).filter(PRECO_TICKER)
     .filter(moeda ∈ {BTCUSDT, ETHUSDT})
     .groupByKey()
     .windowedBy(TimeWindows.ofSizeAndGrace(10s, 2s))          // tumbling
     .aggregate(PrimeiroUltimo)                                // pode reaproveitar a classe da task 02
     .suppress(untilWindowCloses(unbounded()))                 // 1 resultado por janela
     .toStream()
     .map((wk, pu) -> (wk.window().start() + "", Variacao(moeda, pct)))   // chave = início da janela
   ```
2. **Separar e juntar (join stream-stream):**
   ```
   btc = variacao.filter(moeda == BTCUSDT)
   eth = variacao.filter(moeda == ETHUSDT)
   btc.join(eth, (b, e) -> Par(b, e), JoinWindows.ofTimeDifferenceWithNoGrace(1s))
   ```
   Como a chave é o início da janela, o join casa exatamente as mesmas janelas. Como o `map` troca a chave, o Streams cria sozinho um tópico de repartition antes do join, para que as duas pontas fiquem co-particionadas. Vale mostrar isso no `topology.describe()`.
3. **Regra (stateless):** `filter(sinais opostos && |b| ≥ 0,05 && |e| ≥ 0,05)` → `mapValues(-> Alerta DIVERGENCIA_BTC_ETH)`.
   - Severidade `CRITICO` se |b − e| ≥ 0,2; caso contrário, `ATENCAO`.
4. `to("eventos-crypto-alertas")` com chave `MERCADO`.
5. Opcional e simples: deixar o par configurável (`app.divergencia.par=BTCUSDT,ETHUSDT`) para demonstrar com outras moedas.

## Variante (se sobrar tempo)
Trocar a regra pontual por uma **correlação de Pearson** dos retornos de 1 s numa hopping window de 5 min. Alertar quando a correlação cair abaixo de 0,3. É mais "inteligente", mas também mais trabalhosa.

## Testes
- `TopologyTestDriver`: janela com BTC +0,1% e ETH −0,1% → 1 alerta. Janela com os dois subindo → nenhum alerta.
- Lembrar de avançar o stream time para o `suppress` emitir.

## Cenário de demo
`testes/cenario_divergencia.py`, que publica BTC subindo e ETH caindo por 15 s. Se o produtor real estiver ligado ao mesmo tempo, use moedas fictícias (`BTCDEMO`/`ETHDEMO`) com o par configurável.
