export interface StreamDescriptor {
  id: string;
  exchange: string;
  channel: string;
  symbol: string;
  depth: number;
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
