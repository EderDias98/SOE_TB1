# Task 02: evento composto (estresse de mercado) em Kafka Streams

**Depende de:** 01. **Arquivo:** `streams-app/.../topologia/EventoCompostoTopologia.java`.
**Requisito do PDF:** "Implementem o evento composto da etapa 1 usando Kafka Streams".

## Regra (a mesma da etapa 1, em `calculador_estresse_mercado.py`)
1. **Spike individual:** |ΔP%| ≥ **0,05%** entre o primeiro e o último preço da moeda numa janela de **30 s**.
2. **Correlação:** **≥ 2 moedas distintas** com spike nos últimos **120 s**.
3. **Disparo:** `ALERTA_ESTRESSE_DE_MERCADO`, severidade `CRITICO`, com **cooldown de 30 s**.

## Topologia
```
stream(primitivos)
  .filter(tipo == PRECO_TICKER)                               // stateless
  .groupByKey()
  .windowedBy(SlidingWindows.ofTimeDifferenceAndGrace(30s, 5s))
  .aggregate(PrimeiroUltimo, ...)                             // stateful: guarda o 1º e o último (ts, preço)
  .toStream()
  .mapValues(-> variação %)                                   // stateless
  .filter(|Δ%| ≥ 0,05)
  .map(-> (moeda, Spike))                                     // tira a chave janelada
  ├─► to("eventos-crypto-spikes")                             // a task 03 consome daqui
  └─► selectKey("MERCADO")                                    // repartition: todas as moedas numa chave só
      .groupByKey()
      .windowedBy(TimeWindows.ofSizeAndGrace(120s, 5s).advanceBy(10s))   // hopping
      .aggregate(Set<String> moedas)
      .toStream()
      .filter(set.size() ≥ 2)
      .processValues(Cooldown30s, "store-cooldown-estresse")  // state store manual
      .mapValues(-> Alerta)
      ├─► to("eventos-crypto-alertas")
      └─► to("eventos-crypto-derivados")                      // mesmo tópico da etapa 1 → o consumidor_04 mostra
```

Detalhes:
- **Spikes repetidos:** a sliding window emite um resultado a cada atualização, então uma moeda "nervosa" gera vários spikes. Para o tópico de spikes isso é aceitável. Para não inflar o volume, dá para limitar a 1 spike por moeda a cada 5 s com um `processValues` e um store.
- **Cooldown:** um `FixedKeyProcessor` com um `KeyValueStore<String, Long>` guardando o último disparo. Se `ts - ultimo < 30 s`, descarta.
- Alternativa ao cooldown: `suppress(untilWindowCloses)` na hopping window, que emite 1 resultado por janela. É mais simples, mas o alerta só sai quando a janela fecha (com atraso de até 120 s). **Citar essa troca na apresentação.**
- `selectKey("MERCADO")` concentra tudo numa partição, como o processo único da etapa 1. É o mesmo motivo (estado global entre moedas), agora explícito na topologia.

## Testes
- `TopologyTestDriver`: 2 moedas com salto de 0,1% dentro de 30 s → 1 alerta com `qtd_moedas_afetadas = 2`.
- 1 moeda só → nenhum alerta.
- Duas correlações a 10 s uma da outra → só 1 alerta (cooldown).

## Como provocar ao vivo
`python testes/produtor_carga.py --moedas 10 --taxa 50 --duracao 120`, porque o script já injeta saltos de 1–3%.

## Pronto quando
O alerta aparece em `eventos-crypto-alertas` **e** no dashboard `:8504` da etapa 1. Comparar lado a lado com o alerta gerado pelo Python é um bom slide.
