import { EventSource } from "eventsource";
import type {
  KlineEnvelope,
  LiquidationEnvelope,
  OrderBookEnvelope,
  ServiceHealthResponse,
  StreamEnvelope,
  StreamHealthResponse,
  StreamListResponse,
  TickerEnvelope,
  TradeEnvelope,
  WarningEvent,
} from "./types.js";

export type {
  BookSyncState,
  EngineHealth,
  Kline,
  KlineEnvelope,
  Liquidation,
  LiquidationEnvelope,
  OrderBook,
  OrderBookEnvelope,
  OrderBookLevel,
  SequenceWindow,
  ServiceHealthResponse,
  StreamDescriptor,
  StreamEnvelope,
  StreamHealthResponse,
  StreamHealthSummary,
  StreamListResponse,
  Ticker,
  TickerEnvelope,
  Trade,
  TradeEnvelope,
  WarningEvent,
} from "./types.js";

export class SidecarClient {
  constructor(private readonly baseUrl = "http://127.0.0.1:9001") {}

  async serviceHealth(): Promise<ServiceHealthResponse> {
    return this.getJson<ServiceHealthResponse>("/health");
  }

  async listStreams(): Promise<StreamListResponse> {
    return this.getJson<StreamListResponse>("/v1alpha1/streams");
  }

  async streamHealth(streamId: string): Promise<StreamHealthResponse> {
    return this.getJson<StreamHealthResponse>(`/v1alpha1/streams/${streamId}/health`);
  }

  async currentOrderBook(streamId: string): Promise<OrderBookEnvelope> {
    return parseOrderBookEnvelope(
      await this.getJson<Record<string, unknown>>(`/v1alpha1/streams/${streamId}/current`),
    );
  }

  async currentStream(streamId: string): Promise<StreamEnvelope> {
    return parseStreamEnvelope(
      await this.getJson<Record<string, unknown>>(`/v1alpha1/streams/${streamId}/current`),
    );
  }

  streamOrderbooks(
    streamId: string,
    onEvent: (event: OrderBookEnvelope | WarningEvent) => void,
  ): EventSource {
    return this.streamEvents(streamId, (event) => {
      if (isWarningEvent(event)) {
        onEvent(event);
        return;
      }

      if (isOrderBookEnvelope(event)) {
        onEvent(event);
      }
    });
  }

  streamTrades(
    streamId: string,
    onEvent: (event: TradeEnvelope | WarningEvent) => void,
  ): EventSource {
    return this.streamEvents(streamId, (event) => {
      if (isWarningEvent(event)) {
        onEvent(event);
        return;
      }

      if (isTradeEnvelope(event)) {
        onEvent(event);
      }
    });
  }

  streamTickers(
    streamId: string,
    onEvent: (event: TickerEnvelope | WarningEvent) => void,
  ): EventSource {
    return this.streamEvents(streamId, (event) => {
      if (isWarningEvent(event)) {
        onEvent(event);
        return;
      }

      if (isTickerEnvelope(event)) {
        onEvent(event);
      }
    });
  }

  streamKlines(
    streamId: string,
    onEvent: (event: KlineEnvelope | WarningEvent) => void,
  ): EventSource {
    return this.streamEvents(streamId, (event) => {
      if (isWarningEvent(event)) {
        onEvent(event);
        return;
      }

      if (isKlineEnvelope(event)) {
        onEvent(event);
      }
    });
  }

  streamLiquidations(
    streamId: string,
    onEvent: (event: LiquidationEnvelope | WarningEvent) => void,
  ): EventSource {
    return this.streamEvents(streamId, (event) => {
      if (isWarningEvent(event)) {
        onEvent(event);
        return;
      }

      if (isLiquidationEnvelope(event)) {
        onEvent(event);
      }
    });
  }

  streamEvents(
    streamId: string,
    onEvent: (event: StreamEnvelope | WarningEvent) => void,
  ): EventSource {
    const source = new EventSource(
      `${this.baseUrl}/v1alpha1/streams/${streamId}/sse`,
    );

    source.addEventListener("bootstrap", (message: MessageEvent) => {
      onEvent(parseStreamEnvelope(JSON.parse(message.data)));
    });
    source.addEventListener("update", (message: MessageEvent) => {
      onEvent(parseStreamEnvelope(JSON.parse(message.data)));
    });
    source.addEventListener("trade", (message: MessageEvent) => {
      onEvent(parseStreamEnvelope(JSON.parse(message.data)));
    });
    source.addEventListener("ticker", (message: MessageEvent) => {
      onEvent(parseStreamEnvelope(JSON.parse(message.data)));
    });
    source.addEventListener("kline", (message: MessageEvent) => {
      onEvent(parseStreamEnvelope(JSON.parse(message.data)));
    });
    source.addEventListener("allLiquidation", (message: MessageEvent) => {
      onEvent(parseStreamEnvelope(JSON.parse(message.data)));
    });
    source.addEventListener("heartbeat", () => {
      // Heartbeats keep sparse SSE streams alive; SDK helpers ignore them.
    });
    source.addEventListener("warning", (message: MessageEvent) => {
      onEvent(JSON.parse(message.data) as WarningEvent);
    });

    return source;
  }

  private async getJson<T>(path: string): Promise<T> {
    const response = await fetch(`${this.baseUrl}${path}`);
    if (!response.ok) {
      throw new Error(`sidecar request failed: ${response.status} ${response.statusText}`);
    }
    return response.json() as Promise<T>;
  }
}

function isOrderBookEnvelope(event: StreamEnvelope): event is OrderBookEnvelope {
  return "book" in event;
}

function isTradeEnvelope(event: StreamEnvelope): event is TradeEnvelope {
  return "trade" in event;
}

function isTickerEnvelope(event: StreamEnvelope): event is TickerEnvelope {
  return "ticker" in event;
}

function isKlineEnvelope(event: StreamEnvelope): event is KlineEnvelope {
  return "kline" in event;
}

function isLiquidationEnvelope(
  event: StreamEnvelope,
): event is LiquidationEnvelope {
  return "liquidation" in event;
}

function isWarningEvent(
  event: StreamEnvelope | WarningEvent,
): event is WarningEvent {
  return event.event === "warning";
}

function parseStreamEnvelope(payload: Record<string, unknown>): StreamEnvelope {
  const channel = parseStreamDescriptor(asRecord(payload.stream)).channel;
  switch (channel) {
    case "orderbook":
      return parseOrderBookEnvelope(payload);
    case "trade":
      return parseTradeEnvelope(payload);
    case "ticker":
      return parseTickerEnvelope(payload);
    case "kline":
      return parseKlineEnvelope(payload);
    case "allLiquidation":
      return parseLiquidationEnvelope(payload);
    default:
      throw new Error(`unsupported stream payload channel: ${channel}`);
  }
}

function parseOrderBookEnvelope(payload: Record<string, unknown>): OrderBookEnvelope {
  return {
    schema_version: asString(payload.schema_version),
    event: asString(payload.event),
    recovery_mode: asString(payload.recovery_mode),
    emitted_at_ms: asNumber(payload.emitted_at_ms),
    stream: parseStreamDescriptor(asRecord(payload.stream)),
    decision: asString(payload.decision),
    sync: parseBookSyncState(asRecord(payload.sync)),
    engine: parseEngineHealth(asRecord(payload.engine)),
    book: parseOrderBook(payloadSection(payload, "book")),
  };
}

function parseTradeEnvelope(payload: Record<string, unknown>): TradeEnvelope {
  return {
    schema_version: asString(payload.schema_version),
    event: asString(payload.event),
    recovery_mode: asString(payload.recovery_mode),
    emitted_at_ms: asNumber(payload.emitted_at_ms),
    stream: parseStreamDescriptor(asRecord(payload.stream)),
    engine: parseEngineHealth(asRecord(payload.engine)),
    trade: parseTrade(payloadSection(payload, "trade")),
  };
}

function parseTickerEnvelope(payload: Record<string, unknown>): TickerEnvelope {
  return {
    schema_version: asString(payload.schema_version),
    event: asString(payload.event),
    recovery_mode: asString(payload.recovery_mode),
    emitted_at_ms: asNumber(payload.emitted_at_ms),
    stream: parseStreamDescriptor(asRecord(payload.stream)),
    engine: parseEngineHealth(asRecord(payload.engine)),
    ticker: parseTicker(payloadSection(payload, "ticker")),
  };
}

function parseKlineEnvelope(payload: Record<string, unknown>): KlineEnvelope {
  return {
    schema_version: asString(payload.schema_version),
    event: asString(payload.event),
    recovery_mode: asString(payload.recovery_mode),
    emitted_at_ms: asNumber(payload.emitted_at_ms),
    stream: parseStreamDescriptor(asRecord(payload.stream)),
    engine: parseEngineHealth(asRecord(payload.engine)),
    kline: parseKline(payloadSection(payload, "kline")),
  };
}

function parseLiquidationEnvelope(payload: Record<string, unknown>): LiquidationEnvelope {
  return {
    schema_version: asString(payload.schema_version),
    event: asString(payload.event),
    recovery_mode: asString(payload.recovery_mode),
    emitted_at_ms: asNumber(payload.emitted_at_ms),
    stream: parseStreamDescriptor(asRecord(payload.stream)),
    engine: parseEngineHealth(asRecord(payload.engine)),
    liquidation: parseLiquidation(payloadSection(payload, "liquidation")),
  };
}

function parseStreamDescriptor(payload: Record<string, unknown>) {
  return {
    id: asString(payload.id),
    exchange: asString(payload.exchange),
    channel: asString(payload.channel),
    symbol: asString(payload.symbol),
    channel_parameter: asNullableString(payload.channel_parameter),
    category: asString(payload.category),
    market_type: asNullableString(payload.market_type),
    testnet: Boolean(payload.testnet),
  };
}

function parseBookSyncState(payload: Record<string, unknown>) {
  const window = asRecord(payload.window);
  return {
    status: asString(payload.status),
    window: {
      last_applied: asNullableNumber(window.last_applied),
      buffered_from: asNullableNumber(window.buffered_from),
      buffered_to: asNullableNumber(window.buffered_to),
    },
  };
}

function parseEngineHealth(payload: Record<string, unknown>) {
  return {
    phase: asString(payload.phase),
    consecutive_failures: asNumber(payload.consecutive_failures),
    successful_reconnects: asNumber(payload.successful_reconnects),
    resync_count: asNumber(payload.resync_count),
    last_error: asNullableString(payload.last_error),
  };
}

function parseOrderBook(payload: Record<string, unknown>) {
  return {
    exchange: asString(payload.exchange),
    symbol: asString(payload.symbol),
    timestamp_ms: asNumber(payload.timestamp_ms),
    nonce: asNullableNumber(payload.nonce),
    sequence: asNullableNumber(payload.sequence),
    bids: asArray(payload.bids).map(parseOrderBookLevel),
    asks: asArray(payload.asks).map(parseOrderBookLevel),
  };
}

function parseOrderBookLevel(payload: unknown) {
  const record = asRecord(payload);
  return {
    price: asString(record.price),
    amount: asString(record.amount),
  };
}

function parseTrade(payload: Record<string, unknown>) {
  return {
    exchange: asString(payload.exchange),
    symbol: asString(payload.symbol),
    trade_id: asNullableString(payload.trade_id),
    timestamp_ms: asNumber(payload.timestamp_ms),
    side: asNullableString(payload.side),
    price: asString(payload.price),
    amount: asString(payload.amount),
  };
}

function parseTicker(payload: Record<string, unknown>) {
  return {
    exchange: asString(payload.exchange),
    symbol: asString(payload.symbol),
    timestamp_ms: asNumber(payload.timestamp_ms),
    bid: asNullableString(payload.bid),
    ask: asNullableString(payload.ask),
    last: asNullableString(payload.last),
    base_volume: asNullableString(payload.base_volume),
    quote_volume: asNullableString(payload.quote_volume),
  };
}

function parseKline(payload: Record<string, unknown>) {
  return {
    exchange: asString(payload.exchange),
    symbol: asString(payload.symbol),
    interval: asString(payload.interval),
    start_ms: asNumber(payload.start_ms),
    end_ms: asNumber(payload.end_ms),
    timestamp_ms: asNumber(payload.timestamp_ms),
    open: asString(payload.open),
    close: asString(payload.close),
    high: asString(payload.high),
    low: asString(payload.low),
    volume: asString(payload.volume),
    turnover: asString(payload.turnover),
    confirm: Boolean(payload.confirm),
  };
}

function parseLiquidation(payload: Record<string, unknown>) {
  return {
    exchange: asString(payload.exchange),
    symbol: asString(payload.symbol),
    timestamp_ms: asNumber(payload.timestamp_ms),
    side: asString(payload.side),
    size: asString(payload.size),
    bankruptcy_price: asString(payload.bankruptcy_price),
  };
}

function payloadSection(
  payload: Record<string, unknown>,
  key: "book" | "trade" | "ticker" | "kline" | "liquidation",
): Record<string, unknown> {
  const nested = payload[key];
  return nested && typeof nested === "object" && !Array.isArray(nested)
    ? asRecord(nested)
    : payload;
}

function asRecord(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("expected object payload");
  }
  return value as Record<string, unknown>;
}

function asArray(value: unknown): unknown[] {
  if (!Array.isArray(value)) {
    throw new Error("expected array payload");
  }
  return value;
}

function asString(value: unknown): string {
  if (value == null) {
    throw new Error("expected string payload");
  }
  return String(value);
}

function asNullableString(value: unknown): string | null {
  return value == null ? null : String(value);
}

function asNumber(value: unknown): number {
  const parsed = Number(value);
  if (Number.isNaN(parsed)) {
    throw new Error("expected numeric payload");
  }
  return parsed;
}

function asNullableNumber(value: unknown): number | null {
  return value == null ? null : asNumber(value);
}
