import EventSource from "eventsource";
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
    return this.getJson<OrderBookEnvelope>(`/v1alpha1/streams/${streamId}/current`);
  }

  async currentStream(streamId: string): Promise<StreamEnvelope> {
    return this.getJson<StreamEnvelope>(`/v1alpha1/streams/${streamId}/current`);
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
      onEvent(JSON.parse(message.data) as OrderBookEnvelope);
    });
    source.addEventListener("update", (message: MessageEvent) => {
      onEvent(JSON.parse(message.data) as OrderBookEnvelope);
    });
    source.addEventListener("trade", (message: MessageEvent) => {
      onEvent(JSON.parse(message.data) as TradeEnvelope);
    });
    source.addEventListener("ticker", (message: MessageEvent) => {
      onEvent(JSON.parse(message.data) as TickerEnvelope);
    });
    source.addEventListener("kline", (message: MessageEvent) => {
      onEvent(JSON.parse(message.data) as KlineEnvelope);
    });
    source.addEventListener("allLiquidation", (message: MessageEvent) => {
      onEvent(JSON.parse(message.data) as LiquidationEnvelope);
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
