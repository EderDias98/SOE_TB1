import { useState } from 'react'
import { formatarHora, formatarPreco } from '../api'
import { NOME_TIPO, TIPOS, type Alerta, type TipoAlerta } from '../tipos'

/** Feed ao vivo dos alertas da etapa 2, com filtro por tipo e detalhes ao clicar. */
export default function FeedAlertas({ alertas }: { alertas: Alerta[] }) {
  const [filtro, setFiltro] = useState<TipoAlerta | 'TODOS'>('TODOS')
  const [aberto, setAberto] = useState<Alerta | null>(null)

  const visiveis = filtro === 'TODOS' ? alertas : alertas.filter((a) => a.tipo_evento === filtro)

  return (
    <>
      <div className="titulo-cartao">
        <h2>Alertas</h2>
        <select value={filtro} onChange={(e) => setFiltro(e.target.value as TipoAlerta | 'TODOS')}>
          <option value="TODOS">Todos os tipos</option>
          {TIPOS.map((t) => (
            <option key={t} value={t}>
              {NOME_TIPO[t]}
            </option>
          ))}
        </select>
      </div>
      {visiveis.length === 0 ? (
        <p className="vazio">Nenhum alerta ainda. Rode um cenário: <code>python testes/demo.py estresse</code></p>
      ) : (
        <ul className="lista-alertas">
          {visiveis.map((a, i) => (
            <li
              key={`${a.tipo_evento}-${a.timestamp}-${i}`}
              className={`alerta sev-${a.severidade}`}
              onClick={() => setAberto(aberto === a ? null : a)}
            >
              <div className="alerta-topo">
                <span className="alerta-tipo">{NOME_TIPO[a.tipo_evento] ?? a.tipo_evento}</span>
                <span className="alerta-hora">{formatarHora(a.timestamp)}</span>
              </div>
              <div className="alerta-descricao">{a.descricao}</div>
              {aberto === a && <Detalhes alerta={a} />}
            </li>
          ))}
        </ul>
      )}
    </>
  )
}

function Detalhes({ alerta }: { alerta: Alerta }) {
  const n = (campo: string) => Number(alerta[campo])
  switch (alerta.tipo_evento) {
    case 'PUMP_AND_DUMP':
      return (
        <dl className="detalhes">
          <dt>Antes</dt><dd>{formatarPreco(n('preco_antes'))}</dd>
          <dt>Pico</dt><dd>{formatarPreco(n('preco_pico'))} (z = {n('z_pump').toFixed(2)})</dd>
          <dt>Vale</dt><dd>{formatarPreco(n('preco_vale'))} (z = {n('z_dump').toFixed(2)})</dd>
          <dt>Sequência</dt><dd>PUMP {String(alerta.relacao_allen)} DUMP</dd>
        </dl>
      )
    case 'CONTAGIO_VOLATILIDADE': {
      const l = alerta.intervalo_lider as number[]
      const s = alerta.intervalo_seguidor as number[]
      return (
        <dl className="detalhes">
          <dt>Relação de Allen</dt><dd><b>{String(alerta.lider)} {String(alerta.relacao_allen)} {String(alerta.seguidor)}</b></dd>
          <dt>{String(alerta.lider)}</dt><dd>{formatarHora(l[0])} → {formatarHora(l[1])}</dd>
          <dt>{String(alerta.seguidor)}</dt><dd>{formatarHora(s[0])} → {formatarHora(s[1])}</dd>
        </dl>
      )
    }
    case 'DIVERGENCIA_BTC_ETH': {
      const par = alerta.par as string[]
      return (
        <dl className="detalhes">
          <dt>{par[0]}</dt><dd>{n('variacao_btc_pct').toFixed(3)}%</dd>
          <dt>{par[1]}</dt><dd>{n('variacao_eth_pct').toFixed(3)}%</dd>
          <dt>Janelas</dt><dd>{String(alerta.relacao_allen)} ({n('janela_segundos')} s)</dd>
        </dl>
      )
    }
    default:
      return (
        <dl className="detalhes">
          <dt>Moedas</dt><dd>{alerta.moedas.join(', ')}</dd>
          <dt>Janela</dt><dd>{n('janela_analise_segundos')} s</dd>
        </dl>
      )
  }
}
