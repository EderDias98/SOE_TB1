// Espelho dos contratos JSON definidos em tasks/00-visao-geral.md (snake_case, como no Kafka).

export type Severidade = 'INFO' | 'ATENCAO' | 'CRITICO'

export type TipoAlerta =
  | 'ALERTA_ESTRESSE_DE_MERCADO'
  | 'CONTAGIO_VOLATILIDADE'
  | 'PUMP_AND_DUMP'
  | 'DIVERGENCIA_BTC_ETH'

export interface Alerta {
  tipo_evento: TipoAlerta
  origem: string
  severidade: Severidade
  timestamp: number
  moedas: string[]
  descricao: string
  [campo: string]: unknown
}

export interface Cotacao {
  tipo_evento: 'PRECO_TICKER'
  moeda: string
  preco: number
  timestamp: number
}

export interface Candle {
  inicio: number
  abertura: number
  maxima: number
  minima: number
  fechamento: number
  amostras: number
}

export interface Intervalo {
  tipo_evento: 'INTERVALO_VOLATILIDADE'
  moeda: string
  inicio: number
  fim: number
  qtd_spikes: number
  maior_variacao_pct: number
}

export interface ResumoZScore {
  moeda: string
  preco: number
  media: number
  desvio: number
  z: number
  timestamp: number
  amostras: number
}

export const NOME_TIPO: Record<TipoAlerta, string> = {
  ALERTA_ESTRESSE_DE_MERCADO: 'Estresse de mercado',
  CONTAGIO_VOLATILIDADE: 'Contágio (Allen)',
  PUMP_AND_DUMP: 'Pump & Dump',
  DIVERGENCIA_BTC_ETH: 'Divergência BTC × ETH',
}

export const TIPOS: TipoAlerta[] = Object.keys(NOME_TIPO) as TipoAlerta[]
