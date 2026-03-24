export interface StreamDescriptor {
  id: string;
  exchange: string;
  channel: string;
  symbol: string;
  channel_parameter: string | null;
  category: string;
  market_type: string | null;
  testnet: boolean;
}

export interface SequenceWindow {
  last_applied: number | null;
  buffered_from: number | null;
  buffered_to: number | null;
}

export interface BookSyncState {
  status: string;
  window: SequenceWindow;
}

export interface EngineHealth {
  phase: string;
  consecutive_failures: number;
  successful_reconnects: number;
  resync_count: number;
  last_error: string | null;
}

export interface OrderBookLevel {
  price: string;
  amount: string;
}

export interface OrderBook {
  exchange: string;
  symbol: string;
  timestamp_ms: number;
  nonce: number | null;
  sequence: number | null;
  bids: OrderBookLevel[];
  asks: OrderBookLevel[];
}

export interface Trade {
  exchange: string;
  symbol: string;
  trade_id: string | null;
  timestamp_ms: number;
  side: string | null;
  price: string;
  amount: string;
}

export interface Ticker {
  exchange: string;
  symbol: string;
  timestamp_ms: number;
  bid: string | null;
  ask: string | null;
  last: string | null;
  base_volume: string | null;
  quote_volume: string | null;
}

export interface Kline {
  exchange: string;
  symbol: string;
  interval: string;
  start_ms: number;
  end_ms: number;
  timestamp_ms: number;
  open: string;
  close: string;
  high: string;
  low: string;
  volume: string;
  turnover: string;
  confirm: boolean;
}

export interface Liquidation {
  exchange: string;
  symbol: string;
  timestamp_ms: number;
  side: string;
  size: string;
  bankruptcy_price: string;
}

export interface OrderBookEnvelope {
  schema_version: string;
  event: string;
  recovery_mode: string;
  emitted_at_ms: number;
  stream: StreamDescriptor;
  decision: string;
  sync: BookSyncState;
  engine: EngineHealth;
  book: OrderBook;
}

export interface TradeEnvelope {
  schema_version: string;
  event: string;
  recovery_mode: string;
  emitted_at_ms: number;
  stream: StreamDescriptor;
  engine: EngineHealth;
  trade: Trade;
}

export interface TickerEnvelope {
  schema_version: string;
  event: string;
  recovery_mode: string;
  emitted_at_ms: number;
  stream: StreamDescriptor;
  engine: EngineHealth;
  ticker: Ticker;
}

export interface KlineEnvelope {
  schema_version: string;
  event: string;
  recovery_mode: string;
  emitted_at_ms: number;
  stream: StreamDescriptor;
  engine: EngineHealth;
  kline: Kline;
}

export interface LiquidationEnvelope {
  schema_version: string;
  event: string;
  recovery_mode: string;
  emitted_at_ms: number;
  stream: StreamDescriptor;
  engine: EngineHealth;
  liquidation: Liquidation;
}

export interface WarningEvent {
  event: "warning";
  skipped: number;
  message: string;
  schema_version: string;
}

export type StreamEnvelope =
  | OrderBookEnvelope
  | TradeEnvelope
  | TickerEnvelope
  | KlineEnvelope
  | LiquidationEnvelope;

export interface StreamHealthResponse {
  schema_version: string;
  ready: boolean;
  stream: StreamDescriptor;
  engine: EngineHealth;
  latest_sync: BookSyncState | null;
  latest_sequence: number | null;
  latest_nonce: number | null;
}

export interface StreamHealthSummary {
  ready: boolean;
  stream: StreamDescriptor;
  engine: EngineHealth;
  latest_sync: BookSyncState | null;
  latest_sequence: number | null;
  latest_nonce: number | null;
}

export interface ServiceHealthResponse {
  schema_version: string;
  service: string;
  total_streams: number;
  ready_streams: number;
  streams: StreamHealthSummary[];
}

export interface StreamListResponse {
  schema_version: string;
  streams: StreamDescriptor[];
}
