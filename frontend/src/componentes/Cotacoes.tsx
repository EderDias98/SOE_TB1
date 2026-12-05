import { useEffect, useRef, useState } from 'react'
import { formatarPreco } from '../api'
import type { Cotacao } from '../tipos'

interface Props {
  precos: Cotacao[]
  selecionada: string
  aoSelecionar: (moeda: string) => void
}

/** Tabela de cotações ao vivo (/topic/precos). A variação é contada desde que a página abriu. */
export default function Cotacoes({ precos, selecionada, aoSelecionar }: Props) {
  const iniciais = useRef(new Map<string, number>())
  const anteriores = useRef(new Map<string, number>())
  const [piscando, setPiscando] = useState<Record<string, 'sobe' | 'desce'>>({})

  useEffect(() => {
    const novos: Record<string, 'sobe' | 'desce'> = {}
    for (const c of precos) {
      if (!iniciais.current.has(c.moeda)) iniciais.current.set(c.moeda, c.preco)
      const anterior = anteriores.current.get(c.moeda)
      if (anterior !== undefined && anterior !== c.preco) novos[c.moeda] = c.preco > anterior ? 'sobe' : 'desce'
      anteriores.current.set(c.moeda, c.preco)
    }
    setPiscando(novos)
    const id = setTimeout(() => setPiscando({}), 600)
    return () => clearTimeout(id)
  }, [precos])

  return (
    <>
      <h2>Cotações</h2>
      {precos.length === 0 ? (
        <p className="vazio">Aguardando cotações do Kafka...</p>
      ) : (
        <table className="tabela-cotacoes">
          <thead>
            <tr>
              <th>Moeda</th>
              <th className="num">Preço (USDT)</th>
              <th className="num">Desde a abertura</th>
            </tr>
          </thead>
          <tbody>
            {precos.map((c) => {
              const inicial = iniciais.current.get(c.moeda) ?? c.preco
              const variacao = ((c.preco - inicial) / inicial) * 100
              return (
                <tr
                  key={c.moeda}
                  className={`${c.moeda === selecionada ? 'selecionada' : ''} ${piscando[c.moeda] ?? ''}`}
                  onClick={() => aoSelecionar(c.moeda)}
                >
                  <td>{c.moeda.replace('USDT', '')}</td>
                  <td className="num">{formatarPreco(c.preco)}</td>
                  <td className={`num ${variacao > 0 ? 'positivo' : variacao < 0 ? 'negativo' : ''}`}>
                    {variacao >= 0 ? '+' : ''}
                    {variacao.toFixed(3)}%
                  </td>
                </tr>
              )
            })}
          </tbody>
        </table>
      )}
    </>
  )
}
