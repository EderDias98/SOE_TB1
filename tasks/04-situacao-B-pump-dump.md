# Task 04: Situação B, Pump & Dump

**Depende de:** 01. **Arquivos:** `topologia/PumpDumpTopologia.java`, `dominio/EstatisticaJanela.java`, `dominio/DetectorPumpDump.java`.
**Requisito do PDF:** situação de interesse nova, com padrão de **sequência** (relação de Allen `BEFORE`/`MEETS` entre dois eventos) e agregação stateful.

## Ideia
Um *pump & dump* é uma alta anômala seguida, pouco depois, de uma queda anômala na **mesma moeda**. Em CEP é um padrão de sequência: `PUMP(z > +2,5)` **seguido de** `DUMP(z < −2,5)` em até **5 min**, sem outro pump no meio.

## Passos
1. **Z-Score em Streams** (refaz o `consumidor_03`, desta vez em Streams):
   ```
   stream(primitivos).filter(PRECO_TICKER).groupByKey()
     .aggregate(EstatisticaJanela::new, (moeda, cotacao, est) -> est.adicionar(cotacao),
                Materialized.as("store-zscore-janela"))
   ```
   `EstatisticaJanela` guarda a deque de (ts, preço) dos últimos **60 s**, como a etapa 1, e calcula μ, σ amostral e z do último preço, com no mínimo 5 amostras. Ela é serializada como JSON no store.
   - Por que não usar `windowedBy`? A janela móvel *por evento* (a cada cotação, olhar os 60 s anteriores) é o que o Z-Score precisa. Uma sliding window daria o mesmo resultado, mas sem acesso ao preço atual isolado. **Explicar essa escolha na apresentação.**
   - Manter também `store-zscore` (moeda → `{media, desvio, z, timestamp}`) para a task 06.
2. **Classificação (stateless):** `mapValues(est -> z)` → `filter(|z| ≥ 2,5)` → `mapValues(-> MarcaZ(PUMP|DUMP, z, preço, ts))`.
3. **Detecção da sequência (stateful):** `processValues(DetectorPumpDump, "store-pump-pendente")`.
   - Chega um PUMP: grava `pendente[moeda] = pump`, ou atualiza se o novo z for maior.
   - Chega um DUMP: se existe pump pendente com `ts_dump - ts_pump ≤ 300 s`, emite `PUMP_AND_DUMP` e limpa o pendente.
   - Um pump pendente com mais de 300 s é descartado. Use um *punctuator* de wall-clock ou simplesmente confira a idade quando o próximo evento chegar.
   - `relacao_allen`: tratando cada marca como um intervalo curto (ts ± 1 s), a relação calculada com `AllenAlgebra` da task 03 deve dar `BEFORE` (ou `MEETS`). Se a 03 ainda não estiver pronta, grave `"BEFORE"` fixo e troque depois.
4. Severidade `CRITICO` se `preco_vale < preco_antes_do_pump`, ou seja, se a moeda devolveu toda a alta. Caso contrário, `ATENCAO`.
5. `to("eventos-crypto-alertas")`.

## Testes
- `EstatisticaJanelaTest`: média e desvio conferem com um cálculo manual.
- `TopologyTestDriver`: 30 preços estáveis, um salto de +3% (PUMP), 20 preços, uma queda de −4% (DUMP) → 1 alerta.
- O mesmo cenário com o DUMP 6 min depois → nenhum alerta.

## Cenário de demo
Criar `testes/cenario_pump_dump.py`, que publica no tópico primitivo uma moeda fictícia `DEMOUSDT` com o padrão completo. Isso deixa a apresentação determinística, sem depender do mercado real.
