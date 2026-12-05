# Task 03: Situação A, contágio de volatilidade (Álgebra de Allen)

**Depende de:** 01 e do tópico `eventos-crypto-spikes` produzido pela 02. Para desenvolver antes, mande spikes à mão com um script ou no `TopologyTestDriver`.
**Arquivos:** `topologia/ContagioAllenTopologia.java`, `dominio/AllenAlgebra.java`, `dominio/Intervalo.java`.
**Requisito do PDF:** situação de interesse nova, com uso da Álgebra de Allen e de session windows e joins.

## Ideia
Um **período de alta volatilidade** de uma moeda é um *intervalo*: começa no primeiro spike e termina quando a moeda fica 15 s sem spike. Session windows produzem exatamente isso. Com os intervalos em mãos, compara-se o intervalo do **BTC** (líder de mercado) com o de cada altcoin e classifica-se a relação de Allen entre eles:

| Relação (BTC × ALT) | Interpretação | Alerta? |
|---|---|---|
| `MEETS`: o BTC termina e a ALT começa logo em seguida | contágio sequencial | ✅ `ATENCAO` |
| `OVERLAPS`: o BTC começa antes e as duas se sobrepõem | BTC puxou o mercado | ✅ `ATENCAO` |
| `CONTAINS`: a ALT ocorre durante o BTC (a ALT está `DURING` o BTC) | contágio sistêmico | ✅ `CRITICO` |
| `EQUALS` / `STARTS` / `FINISHES` | movimento simultâneo | ✅ `CRITICO` |
| `BEFORE` / `AFTER` (com distância > 15 s) | eventos isolados | ❌ |
| `OVERLAPPED_BY`, `MET_BY`: a ALT começou antes | a ALT liderou (notícia local) | ✅ `INFO` |

## Passos
1. **`dominio/AllenAlgebra`:** `static Relacao classificar(Intervalo a, Intervalo b)` devolvendo uma das **13 relações** (`BEFORE, MEETS, OVERLAPS, STARTS, DURING, FINISHES, EQUALS` e as inversas). Usar uma tolerância `ε` (ex.: 1 s) nas comparações de igualdade, porque timestamps exatos quase nunca coincidem. **Teste unitário com as 13 relações.** Esta é a parte mais "acadêmica"; vale um slide com o desenho clássico das 13 relações.
2. **Intervalos (session window):**
   ```
   stream(spikes).groupByKey()
     .windowedBy(SessionWindows.ofInactivityGapAndGrace(15s, 5s))
     .count()      // ou aggregate: qtd de spikes e Δ% máximo
     .suppress(Suppressed.untilWindowCloses(unbounded()))   // emite o intervalo só quando fecha
     .toStream()
     .map(-> (moeda, IntervaloVolatilidade(inicio=window.start, fim=window.end, qtd)))
     .filter(qtd ≥ 2)                                       // ignora "intervalos" de 1 spike
     → to("eventos-crypto-intervalos")
   ```
   Materializar também os últimos N intervalos por moeda em `store-intervalos`, para o Gantt da task 06/07.
3. **Join BTC × altcoins:**
   ```
   intervalos = stream("eventos-crypto-intervalos")
   btc  = intervalos.filter(moeda == BTCUSDT).selectKey("MERCADO")
   alts = intervalos.filter(moeda != BTCUSDT).selectKey("MERCADO")
   btc.join(alts, (b, a) -> AllenAlgebra.classificar(b, a) ...,
            JoinWindows.ofTimeDifferenceAndGrace(2min, 10s))
      .filter(relação gera alerta)
      .mapValues(-> Alerta CONTAGIO_VOLATILIDADE)
      → to("eventos-crypto-alertas")
   ```
   O timestamp do registro do intervalo é o `fim` (é o momento em que ele foi emitido), então a janela de join de 2 min aproxima intervalos "próximos".
4. **O líder pode ser configurável** (`app.contagio.lider=BTCUSDT`). Para demonstrar, também dá para usar ETH como líder.

## Testes
- `AllenAlgebraTest`: um caso por relação.
- `TopologyTestDriver`: spikes do BTC em t=0..20 s e do ETH em t=10..35 s → `OVERLAPS` → 1 alerta. **Atenção:** é preciso avançar o *stream time* (mandar um spike qualquer em t=60 s) para a sessão fechar e o `suppress` emitir.

## Cuidados
- Session windows com `suppress` só emitem quando chega um evento novo depois de `fim + gap + grace`. Com pouco tráfego, o alerta demora. Na demo, o produtor de carga resolve.
- Se o BTC quase não oscilar na demo, troque o líder ou baixe o limiar do spike da 02 (`0,05%` → `0,03%`) **somente no perfil de demo**.
