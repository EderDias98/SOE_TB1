import { useEffect, useState } from 'react'
import { buscar, useConectado, useTopico } from './api'
import { NOME_TIPO, TIPOS, type Alerta, type Cotacao } from './tipos'
import Cotacoes from './componentes/Cotacoes'
import GraficoCandles from './componentes/GraficoCandles'
import FeedAlertas from './componentes/FeedAlertas'
import LinhaTempoAllen from './componentes/LinhaTempoAllen'

const MAX_ALERTAS = 200

export default function App() {
  const [alertas, setAlertas] = useState<Alerta[]>([])
  const [precos, setPrecos] = useState<Cotacao[]>([])
  const [moeda, setMoeda] = useState('BTCUSDT')
  const [estadoStreams, setEstadoStreams] = useState('...')
  const conectado = useConectado()

  // carga inicial dos alertas recentes; depois eles chegam pelo WebSocket
  useEffect(() => {
    buscar<Alerta[]>('/api/alertas?limite=200').then(setAlertas).catch(() => {})
  }, [])

  useTopico<Alerta>('/topic/alertas', (alerta) =>
    setAlertas((atuais) => [alerta, ...atuais].slice(0, MAX_ALERTAS)),
  )
  useTopico<Cotacao[]>('/topic/precos', setPrecos)

  useEffect(() => {
    const verificar = () =>
      fetch('/api/saude')
        .then((r) => r.json())
        .then((s) => setEstadoStreams(s.kafka_streams))
        .catch(() => setEstadoStreams('OFFLINE'))
    verificar()
    const id = setInterval(verificar, 5000)
    return () => clearInterval(id)
  }, [])

  const contagem = (tipo: string) => alertas.filter((a) => a.tipo_evento === tipo).length
  const saudavel = conectado && estadoStreams === 'RUNNING'

  return (
    <div className="pagina">
      <header className="cabecalho">
        <div>
          <h1>Monitor Cripto</h1>
          <p className="subtitulo">Processamento de eventos complexos com Apache Kafka Streams</p>
        </div>
        <div className="contadores">
          {TIPOS.map((tipo) => (
            <div key={tipo} className="contador">
              <span className="contador-valor">{contagem(tipo)}</span>
              <span className="contador-rotulo">{NOME_TIPO[tipo]}</span>
            </div>
          ))}
        </div>
        <div className={`status ${saudavel ? 'ok' : 'falha'}`} title="Kafka Streams / WebSocket">
          <span className="ponto" />
          Streams: {estadoStreams} · WS: {conectado ? 'conectado' : 'desconectado'}
        </div>
      </header>

      <main className="grade">
        <section className="cartao area-grafico">
          <GraficoCandles moeda={moeda} moedas={precos.map((p) => p.moeda)} aoTrocarMoeda={setMoeda} alertas={alertas} />
        </section>
        <section className="cartao area-cotacoes">
          <Cotacoes precos={precos} selecionada={moeda} aoSelecionar={setMoeda} />
        </section>
        <section className="cartao area-allen">
          <LinhaTempoAllen alertas={alertas} />
        </section>
        <section className="cartao area-alertas">
          <FeedAlertas alertas={alertas} />
        </section>
      </main>
    </div>
  )
}
