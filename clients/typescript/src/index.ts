import EventSource from "eventsource";
import type {
  OrderBookEnvelope,
  ServiceHealthResponse,
  StreamHealthResponse,
  StreamListResponse,
} from "./types.js";

export type {
  BookSyncState,
  EngineHealth,
  OrderBook,
  OrderBookEnvelope,
  OrderBookLevel,
  SequenceWindow,
  ServiceHealthResponse,
  StreamDescriptor,
  StreamHealthResponse,
  StreamHealthSummary,
  StreamListResponse,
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

  streamOrderbooks(
    streamId: string,
    onEvent: (event: OrderBookEnvelope | { event: "warning"; skipped: number; message: string; schema_version: string }) => void,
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
    source.addEventListener("warning", (message: MessageEvent) => {
      onEvent(JSON.parse(message.data) as { event: "warning"; skipped: number; message: string; schema_version: string });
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
