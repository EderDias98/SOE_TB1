import { useEffect, useRef, useState } from 'react'
import {
  CandlestickSeries,
  ColorType,
  createChart,
  createSeriesMarkers,
  type IChartApi,
  type ISeriesApi,
  type ISeriesMarkersPluginApi,
  type SeriesMarker,
  type Time,
  type UTCTimestamp,
} from 'lightweight-charts'
import { buscar, formatarPreco } from '../api'
import type { Alerta, Candle, ResumoZScore } from '../tipos'

interface Props {
  moeda: string
  moedas: string[]
  aoTrocarMoeda: (moeda: string) => void
  alertas: Alerta[]
}

const COR_SEVERIDADE = { INFO: '#5aa9ff', ATENCAO: '#f5b941', CRITICO: '#ff5d5d' } as const
const SIGLA_TIPO: Record<string, string> = {
  ALERTA_ESTRESSE_DE_MERCADO: 'E',
  CONTAGIO_VOLATILIDADE: 'C',
  PUMP_AND_DUMP: 'P',
  DIVERGENCIA_BTC_ETH: 'D',
}

/** Candles de 1 min (store-candles-1m, via Interactive Queries) com marcadores dos alertas da moeda. */
export default function GraficoCandles({ moeda, moedas, aoTrocarMoeda, alertas }: Props) {
  const recipiente = useRef<HTMLDivElement>(null)
  const grafico = useRef<IChartApi | null>(null)
  const serie = useRef<ISeriesApi<'Candlestick'> | null>(null)
  const marcadores = useRef<ISeriesMarkersPluginApi<Time> | null>(null)
  const [candles, setCandles] = useState<Candle[]>([])
  const [zscore, setZscore] = useState<ResumoZScore | null>(null)

  useEffect(() => {
    const chart = createChart(recipiente.current!, {
      autoSize: true,
      layout: { background: { type: ColorType.Solid, color: 'transparent' }, textColor: '#9fb0c8' },
      grid: { vertLines: { color: '#1b2c44' }, horzLines: { color: '#1b2c44' } },
      timeScale: { timeVisible: true, secondsVisible: false, borderColor: '#2a3d5a' },
      rightPriceScale: { borderColor: '#2a3d5a' },
      localization: { priceFormatter: formatarPreco },
    })
    const s = chart.addSeries(CandlestickSeries, {
      upColor: '#2ecc8f', downColor: '#ff5d5d', borderVisible: false,
      wickUpColor: '#2ecc8f', wickDownColor: '#ff5d5d',
    })
    grafico.current = chart
    serie.current = s
    marcadores.current = createSeriesMarkers(s, [])
    return () => chart.remove()
  }, [])

  // recarrega os candles a cada 5 s (o candle do minuto atual vai sendo atualizado no store)
  useEffect(() => {
    let ativo = true
    const carregar = () => {
      buscar<Candle[]>(`/api/moedas/${moeda}/candles?minutos=120`)
        .then((dados) => ativo && setCandles(dados))
        .catch(() => {})
      buscar<ResumoZScore>(`/api/moedas/${moeda}/zscore`)
        .then((z) => ativo && setZscore(z))
        .catch(() => ativo && setZscore(null))
    }
    setCandles([])
    carregar()
    const id = setInterval(carregar, 5000)
    return () => {
      ativo = false
      clearInterval(id)
    }
  }, [moeda])

  useEffect(() => {
    serie.current?.setData(
      candles.map((c) => ({
        time: c.inicio as UTCTimestamp,
        open: c.abertura,
        high: c.maxima,
        low: c.minima,
        close: c.fechamento,
      })),
    )
    // Não usa fitContent(): com poucos candles ele aumenta tanto o espaçamento entre barras
    // que uma única vela ocupa a largura inteira (o "bloco" vermelho). O autoscroll padrão
    // mantém a escala normal e acompanha os candles mais recentes.
  }, [candles])

  useEffect(() => {
    if (candles.length === 0) {
      marcadores.current?.setMarkers([])
      return
    }
    const primeiro = candles[0].inicio
    const marcas: SeriesMarker<Time>[] = alertas
      .filter((a) => a.moedas.includes(moeda) && a.timestamp >= primeiro)
      .map((a) => ({
        time: (Math.floor(a.timestamp / 60) * 60) as UTCTimestamp, // alinha ao início do candle
        position: 'aboveBar' as const,
        color: COR_SEVERIDADE[a.severidade],
        shape: 'arrowDown' as const,
        text: SIGLA_TIPO[a.tipo_evento] ?? '!',
      }))
      .sort((a, b) => (a.time as number) - (b.time as number))
    marcadores.current?.setMarkers(marcas)
  }, [alertas, candles, moeda])

  const opcoes = moedas.includes(moeda) ? moedas : [moeda, ...moedas]

  return (
    <>
      <div className="titulo-cartao">
        <h2>Candles de 1 minuto</h2>
        <select value={moeda} onChange={(e) => aoTrocarMoeda(e.target.value)}>
          {opcoes.map((m) => (
            <option key={m} value={m}>
              {m}
            </option>
          ))}
        </select>
        {zscore && (
          <span className={`zscore ${Math.abs(zscore.z) >= 2.5 ? 'anomalo' : ''}`}
                title={`μ = ${formatarPreco(zscore.media)} · σ = ${zscore.desvio.toExponential(2)} (${zscore.amostras} cotações em 60 s)`}>
            Z-Score agora: {zscore.z >= 0 ? '+' : ''}
            {zscore.z.toFixed(2)}
          </span>
        )}
      </div>
      <div ref={recipiente} className="grafico" />
      <p className="legenda">
        Marcadores: <b>E</b> estresse · <b>C</b> contágio · <b>P</b> pump &amp; dump · <b>D</b> divergência
      </p>
    </>
  )
}
