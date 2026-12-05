import { Client } from '@stomp/stompjs'
import { useEffect, useRef, useState } from 'react'

/** GET na API REST do streams-app (via proxy do Vite). Lança erro se o status não for 2xx. */
export async function buscar<T>(caminho: string): Promise<T> {
  const resposta = await fetch(caminho)
  if (!resposta.ok) {
    throw new Error(`${caminho}: HTTP ${resposta.status}`)
  }
  return resposta.json() as Promise<T>
}

type Ouvinte = (corpo: unknown) => void

/** Uma única conexão STOMP compartilhada pela página; os componentes assinam destinos com useTopico. */
const ouvintes = new Map<string, Set<Ouvinte>>()
const assinaturas = new Map<string, { unsubscribe: () => void }>()
const ouvintesConexao = new Set<(conectado: boolean) => void>()

const cliente = new Client({
  brokerURL: `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/ws`,
  reconnectDelay: 3000,
  onConnect: () => {
    assinaturas.clear()
    for (const destino of ouvintes.keys()) {
      assinar(destino)
    }
    ouvintesConexao.forEach((f) => f(true))
  },
  onWebSocketClose: () => ouvintesConexao.forEach((f) => f(false)),
})
cliente.activate()

function assinar(destino: string) {
  if (!cliente.connected || assinaturas.has(destino)) return
  const assinatura = cliente.subscribe(destino, (mensagem) => {
    const corpo = JSON.parse(mensagem.body)
    ouvintes.get(destino)?.forEach((f) => f(corpo))
  })
  assinaturas.set(destino, assinatura)
}

/** Chama {@code aoReceber} a cada mensagem publicada no destino (ex.: /topic/alertas). */
export function useTopico<T>(destino: string, aoReceber: (corpo: T) => void) {
  const callback = useRef(aoReceber)
  callback.current = aoReceber

  useEffect(() => {
    const ouvinte: Ouvinte = (corpo) => callback.current(corpo as T)
    if (!ouvintes.has(destino)) ouvintes.set(destino, new Set())
    ouvintes.get(destino)!.add(ouvinte)
    assinar(destino)
    return () => {
      ouvintes.get(destino)?.delete(ouvinte)
    }
  }, [destino])
}

export function useConectado(): boolean {
  const [conectado, setConectado] = useState(cliente.connected)
  useEffect(() => {
    ouvintesConexao.add(setConectado)
    return () => {
      ouvintesConexao.delete(setConectado)
    }
  }, [])
  return conectado
}

export function formatarPreco(preco: number): string {
  const casas = preco >= 1000 ? 2 : preco >= 1 ? 4 : 6
  return preco.toLocaleString('pt-BR', { minimumFractionDigits: casas, maximumFractionDigits: casas })
}

export function formatarHora(segundos: number): string {
  return new Date(segundos * 1000).toLocaleTimeString('pt-BR')
}
