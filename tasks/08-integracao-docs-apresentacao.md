# Task 08: integração, orquestração, documentação e apresentação

**Depende de:** todas. Os slides podem começar antes, a partir dos arquivos das tasks.

## Orquestração (`executar_projeto.py`)
- Adicionar uma flag `--etapa2` (ou torná-la o padrão) que:
  - depois de `admin_topicos.py`, inicia `streams-app` (`mvnw spring-boot:run`, ou `java -jar streams-app/target/*.jar` se já estiver compilado) e espera `GET localhost:8080/api/saude` responder 200;
  - inicia o front (`npm run dev --prefix frontend`);
  - opcionalmente **não** inicia os consumidores e dashboards Python da etapa 1 (`--sem-etapa1`), para economizar memória na demo.
- No Windows, `mvnw.cmd` e `npm.cmd` precisam de `shell=True` ou do caminho com `.cmd`.
- Verificar se o Java 21 e o Node estão instalados e dar uma mensagem clara se faltar algum.

## Scripts de cenário (demo determinística)
Reunir em `testes/demo.py` os cenários das tasks 04 e 05 e um cenário de contágio (BTC oscila, ETH começa 10 s depois), com o comando `python testes/demo.py contagio|pumpdump|divergencia|estresse`. Na apresentação, um terminal roda o cenário e o navegador mostra o alerta chegando.

## Documentação
Atualizar `docs/README.md` com:
- novo diagrama de arquitetura (Python → Kafka → Streams → Web);
- uma seção por topologia, com o desenho da topologia (dá para gerar o texto com `topology.describe()` e colar num visualizador como o *kafka-streams-viz*);
- tabela "requisito do PDF → onde está atendido" (abaixo);
- como executar a etapa 2.

| Requisito (Projeto2.pdf) | Onde |
|---|---|
| Evento composto da etapa 1 em Kafka Streams | Task 02 |
| 3 situações novas | Tasks 03, 04 e 05 |
| Álgebra de Allen | 03 (13 relações, intervalos por session window), 04 (`BEFORE`) e 05 (`EQUALS`) |
| Operações stateless | `filter`, `map`, `mapValues`, `selectKey` (todas) |
| Operações stateful | `aggregate`, `count`, stores, `processValues` (02, 03, 04) |
| Joins | stream-stream: 03 (BTC × alts) e 05 (BTC × ETH) |
| Janelas | sliding (02), hopping (02), session (03), tumbling (05 e candles) |
| Arquitetura web | Spring Boot (REST, IQ e WebSocket) com React |
| Criatividade | candles, Gantt de Allen, Interactive Queries, cenários de demo |

## Apresentação (sugestão de roteiro, cerca de 10 slides)
1. O que mudou desde a etapa 1: de consumidores Python com estado manual para topologias declarativas em Kafka Streams.
2. Arquitetura nova. O produtor continua em Python e o processamento é em Java, o que mostra o desacoplamento entre linguagens proporcionado pelo Kafka.
3. Evento composto: topologia em Streams × código da etapa 1, lado a lado.
4. Álgebra de Allen: as 13 relações e como mapeamos o contágio.
5. Situações A, B e C: um slide cada, com o diagrama da topologia.
6. Garantias: `exactly_once_v2`, changelog dos stores e o que acontece se a aplicação cair (o estado é restaurado do changelog). **Isso resolve a limitação da etapa 1**, em que as janelas ficavam só na RAM e se perdiam.
7. Demo ao vivo com `testes/demo.py`.
8. Corrigir as divergências dos slides da etapa 1: KRaft em vez de ZooKeeper, limiares do spike e `acks=1` no produtor primitivo.

## Pronto quando
Uma pessoa do grupo que não participou de uma task consegue subir tudo com um comando e rodar os 4 cenários de demo.
