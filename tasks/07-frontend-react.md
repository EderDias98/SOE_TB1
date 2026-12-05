# Task 07: front-end React

**Depende de:** só dos contratos em `00-visao-geral.md` e da API da `06-backend-web.md`. **Pode começar já, com dados mockados.**
**Pasta:** `frontend/` (Vite, React e TypeScript).
**Requisito do PDF:** "cliente (front-end) que permita visualização dos dados de forma amigável".

## Stack
- `npm create vite@latest frontend -- --template react-ts`
- Gráficos: `lightweight-charts` (candles) e `recharts` (Z-Score, se usado).
- WebSocket: `@stomp/stompjs` com `sockjs-client`.
- Estilo: CSS simples ou Tailwind, o que o grupo dominar. Tema escuro combina com os slides da etapa 1.

## Telas (página única, com abas ou grid)
1. **Cabeçalho:** status do backend (`/api/saude`) e contadores de alertas por tipo.
2. **Cotações:** tabela com as moedas, o preço e a variação desde que a página abriu, atualizada por `/topic/precos`. A linha pisca em verde ou vermelho quando o preço muda.
3. **Gráfico:** candles de 1 min da moeda selecionada (`/api/moedas/{m}/candles`), com marcadores nos instantes de alertas daquela moeda (`series.setMarkers`).
4. **Feed de alertas:** lista ao vivo (`/topic/alertas`), cor por severidade e filtro por `tipo_evento`. Ao clicar num alerta, abre os detalhes: para `PUMP_AND_DUMP`, mostra o pico e o vale; para `CONTAGIO_VOLATILIDADE`, mostra a relação de Allen.
5. **Linha do tempo de Allen (o diferencial):** um Gantt com uma linha por moeda e barras para os intervalos de volatilidade (`/api/intervalos` + `/topic/intervalos`). Quando chega um `CONTAGIO_VOLATILIDADE`, destacar as duas barras e escrever a relação (`OVERLAPS`, `MEETS`...) entre elas. Dá para fazer com SVG puro: eixo x = tempo dos últimos 10 min, eixo y = moedas.

## Organização sugerida
```
src/
  api/cliente.ts        # fetch para a REST
  api/ws.ts             # conexão STOMP + hook useTopico(destino)
  tipos.ts              # tipos TS espelhando os contratos JSON
  mocks/                # alertas e intervalos de exemplo (para desenvolver sem backend)
  componentes/Cotacoes.tsx, GraficoCandles.tsx, FeedAlertas.tsx, LinhaTempoAllen.tsx
```
Use `VITE_USAR_MOCK=true` para trocar a API pelos mocks enquanto o backend não estiver pronto.

## Pronto quando
- `npm run dev` abre em `:5173` e mostra dados reais com o backend ligado.
- `npm run build` termina sem erros.
- Os 4 tipos de alerta aparecem no feed com cores distintas.
