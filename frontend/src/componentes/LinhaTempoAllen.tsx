import { useEffect, useMemo, useState } from 'react'
import { buscar, formatarHora, useTopico } from '../api'
import type { Alerta, Intervalo } from '../tipos'

const JANELA_SEGUNDOS = 10 * 60
const LARGURA = 900
const ALTURA_LINHA = 34
const MARGEM_ESQ = 90
const MARGEM_TOPO = 28

/**
 * Gantt dos intervalos de volatilidade (session windows) dos últimos 10 minutos.
 * O último alerta de contágio destaca o par de intervalos e escreve a relação de Allen entre eles.
 */
export default function LinhaTempoAllen({ alertas }: { alertas: Alerta[] }) {
  const [intervalos, setIntervalos] = useState<Intervalo[]>([])
  const [agora, setAgora] = useState(Date.now() / 1000)

  useEffect(() => {
    buscar<Intervalo[]>(`/api/intervalos?desde=${Date.now() / 1000 - JANELA_SEGUNDOS}`)
      .then(setIntervalos)
      .catch(() => {})
    const id = setInterval(() => setAgora(Date.now() / 1000), 1000)
    return () => clearInterval(id)
  }, [])

  useTopico<Intervalo>('/topic/intervalos', (i) => setIntervalos((atuais) => [...atuais, i]))

  const inicio = agora - JANELA_SEGUNDOS
  const visiveis = intervalos.filter((i) => i.fim >= inicio)
  const moedas = useMemo(() => [...new Set(visiveis.map((i) => i.moeda))].sort(), [visiveis])
  const contagio = alertas.find((a) => a.tipo_evento === 'CONTAGIO_VOLATILIDADE' && a.timestamp >= inicio)

  const x = (t: number) => MARGEM_ESQ + ((t - inicio) / JANELA_SEGUNDOS) * (LARGURA - MARGEM_ESQ - 10)
  const y = (moeda: string) => MARGEM_TOPO + moedas.indexOf(moeda) * ALTURA_LINHA
  const altura = MARGEM_TOPO + Math.max(moedas.length, 1) * ALTURA_LINHA + 10

  const destacado = (i: Intervalo) => {
    if (!contagio) return false
    const l = contagio.intervalo_lider as number[]
    const s = contagio.intervalo_seguidor as number[]
    return (i.moeda === contagio.lider && i.inicio === l[0] && i.fim === l[1])
      || (i.moeda === contagio.seguidor && i.inicio === s[0] && i.fim === s[1])
  }

  const marcas = Array.from({ length: 6 }, (_, k) => inicio + (k * JANELA_SEGUNDOS) / 5)

  return (
    <>
      <div className="titulo-cartao">
        <h2>Linha do tempo de volatilidade (Álgebra de Allen)</h2>
        {contagio && (
          <span className="relacao-allen">
            {String(contagio.lider).replace('USDT', '')} <b>{String(contagio.relacao_allen)}</b>{' '}
            {String(contagio.seguidor).replace('USDT', '')}
          </span>
        )}
      </div>
      {moedas.length === 0 ? (
        <p className="vazio">
          Nenhum intervalo de volatilidade nos últimos 10 minutos. Um intervalo vai do primeiro ao último spike de
          uma moeda e fecha após 15 s sem spikes.
        </p>
      ) : (
        <svg viewBox={`0 0 ${LARGURA} ${altura}`} className="gantt" role="img" aria-label="Intervalos de volatilidade por moeda">
          {marcas.map((t) => (
            <g key={t}>
              <line x1={x(t)} x2={x(t)} y1={MARGEM_TOPO - 6} y2={altura - 6} className="gantt-grade" />
              <text x={x(t)} y={16} className="gantt-tempo" textAnchor="middle">{formatarHora(t)}</text>
            </g>
          ))}
          {moedas.map((m) => (
            <text key={m} x={8} y={y(m) + 22} className="gantt-moeda">{m.replace('USDT', '')}</text>
          ))}
          {visiveis.map((i, k) => (
            <rect
              key={`${i.moeda}-${i.inicio}-${k}`}
              x={x(Math.max(i.inicio, inicio))}
              y={y(i.moeda) + 5}
              width={Math.max(x(i.fim) - x(Math.max(i.inicio, inicio)), 3)}
              height={ALTURA_LINHA - 10}
              rx={4}
              className={destacado(i) ? 'gantt-barra destacada' : 'gantt-barra'}
            >
              <title>
                {i.moeda}: {formatarHora(i.inicio)} → {formatarHora(i.fim)} · {i.qtd_spikes} spikes · até{' '}
                {i.maior_variacao_pct.toFixed(3)}%
              </title>
            </rect>
          ))}
        </svg>
      )}
    </>
  )
}
