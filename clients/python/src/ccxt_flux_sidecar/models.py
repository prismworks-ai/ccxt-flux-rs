from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any


@dataclass(slots=True)
class OrderBookLevel:
    price: Decimal
    amount: Decimal


@dataclass(slots=True)
class OrderBook:
    exchange: str
    symbol: str
    timestamp_ms: int
    nonce: int | None
    sequence: int | None
    bids: list[OrderBookLevel]
    asks: list[OrderBookLevel]


@dataclass(slots=True)
class Trade:
    exchange: str
    symbol: str
    trade_id: str | None
    timestamp_ms: int
    side: str | None
    price: Decimal
    amount: Decimal


@dataclass(slots=True)
class Ticker:
    exchange: str
    symbol: str
    timestamp_ms: int
    bid: Decimal | None
    ask: Decimal | None
    last: Decimal | None
    base_volume: Decimal | None
    quote_volume: Decimal | None


@dataclass(slots=True)
class Kline:
    exchange: str
    symbol: str
    interval: str
    start_ms: int
    end_ms: int
    timestamp_ms: int
    open: Decimal
    close: Decimal
    high: Decimal
    low: Decimal
    volume: Decimal
    turnover: Decimal
    confirm: bool


@dataclass(slots=True)
class Liquidation:
    exchange: str
    symbol: str
    timestamp_ms: int
    side: str
    size: Decimal
    bankruptcy_price: Decimal


@dataclass(slots=True)
class StreamDescriptor:
    id: str
    exchange: str
    channel: str
    symbol: str
    channel_parameter: str | None
    category: str
    market_type: str | None
    testnet: bool


@dataclass(slots=True)
class SequenceWindow:
    last_applied: int | None
    buffered_from: int | None
    buffered_to: int | None


@dataclass(slots=True)
class BookSyncState:
    status: str
    window: SequenceWindow


@dataclass(slots=True)
class EngineHealth:
    phase: str
    consecutive_failures: int
    successful_reconnects: int
    resync_count: int
    last_error: str | None


@dataclass(slots=True)
class OrderBookEnvelope:
    schema_version: str
    event: str
    recovery_mode: str
    emitted_at_ms: int
    stream: StreamDescriptor
    decision: str
    sync: BookSyncState
    engine: EngineHealth
    book: OrderBook


@dataclass(slots=True)
class TradeEnvelope:
    schema_version: str
    event: str
    recovery_mode: str
    emitted_at_ms: int
    stream: StreamDescriptor
    engine: EngineHealth
    trade: Trade


@dataclass(slots=True)
class TickerEnvelope:
    schema_version: str
    event: str
    recovery_mode: str
    emitted_at_ms: int
    stream: StreamDescriptor
    engine: EngineHealth
    ticker: Ticker


@dataclass(slots=True)
class KlineEnvelope:
    schema_version: str
    event: str
    recovery_mode: str
    emitted_at_ms: int
    stream: StreamDescriptor
    engine: EngineHealth
    kline: Kline


@dataclass(slots=True)
class LiquidationEnvelope:
    schema_version: str
    event: str
    recovery_mode: str
    emitted_at_ms: int
    stream: StreamDescriptor
    engine: EngineHealth
    liquidation: Liquidation


StreamEnvelope = (
    OrderBookEnvelope
    | TradeEnvelope
    | TickerEnvelope
    | KlineEnvelope
    | LiquidationEnvelope
)


@dataclass(slots=True)
class StreamHealthResponse:
    schema_version: str
    ready: bool
    stream: StreamDescriptor
    engine: EngineHealth
    latest_sync: BookSyncState | None
    latest_sequence: int | None
    latest_nonce: int | None


@dataclass(slots=True)
class StreamListResponse:
    schema_version: str
    streams: list[StreamDescriptor]


@dataclass(slots=True)
class StreamHealthSummary:
    ready: bool
    stream: StreamDescriptor
    engine: EngineHealth
    latest_sync: BookSyncState | None
    latest_sequence: int | None
    latest_nonce: int | None


@dataclass(slots=True)
class ServiceHealthResponse:
    schema_version: str
    service: str
    total_streams: int
    ready_streams: int
    streams: list[StreamHealthSummary]


def parse_service_health(payload: dict[str, Any]) -> ServiceHealthResponse:
    return ServiceHealthResponse(
        schema_version=str(payload["schema_version"]),
        service=str(payload["service"]),
        total_streams=int(payload["total_streams"]),
        ready_streams=int(payload["ready_streams"]),
        streams=[parse_stream_health_summary(item) for item in payload["streams"]],
    )


def parse_stream_list(payload: dict[str, Any]) -> StreamListResponse:
    return StreamListResponse(
        schema_version=str(payload["schema_version"]),
        streams=[parse_stream_descriptor(item) for item in payload["streams"]],
    )


def parse_stream_health(payload: dict[str, Any]) -> StreamHealthResponse:
    return StreamHealthResponse(
        schema_version=str(payload["schema_version"]),
        ready=bool(payload["ready"]),
        stream=parse_stream_descriptor(payload["stream"]),
        engine=parse_engine_health(payload["engine"]),
        latest_sync=_parse_optional_sync(payload.get("latest_sync")),
        latest_sequence=_parse_optional_int(payload.get("latest_sequence")),
        latest_nonce=_parse_optional_int(payload.get("latest_nonce")),
    )


def parse_orderbook_envelope(payload: dict[str, Any]) -> OrderBookEnvelope:
    return OrderBookEnvelope(
        schema_version=str(payload["schema_version"]),
        event=str(payload["event"]),
        recovery_mode=str(payload["recovery_mode"]),
        emitted_at_ms=int(payload["emitted_at_ms"]),
        stream=parse_stream_descriptor(payload["stream"]),
        decision=str(payload["decision"]),
        sync=parse_sync_state(payload["sync"]),
        engine=parse_engine_health(payload["engine"]),
        book=parse_orderbook(_payload_section(payload, "book")),
    )


def parse_trade_envelope(payload: dict[str, Any]) -> TradeEnvelope:
    return TradeEnvelope(
        schema_version=str(payload["schema_version"]),
        event=str(payload["event"]),
        recovery_mode=str(payload["recovery_mode"]),
        emitted_at_ms=int(payload["emitted_at_ms"]),
        stream=parse_stream_descriptor(payload["stream"]),
        engine=parse_engine_health(payload["engine"]),
        trade=parse_trade(_payload_section(payload, "trade")),
    )


def parse_ticker_envelope(payload: dict[str, Any]) -> TickerEnvelope:
    return TickerEnvelope(
        schema_version=str(payload["schema_version"]),
        event=str(payload["event"]),
        recovery_mode=str(payload["recovery_mode"]),
        emitted_at_ms=int(payload["emitted_at_ms"]),
        stream=parse_stream_descriptor(payload["stream"]),
        engine=parse_engine_health(payload["engine"]),
        ticker=parse_ticker(_payload_section(payload, "ticker")),
    )


def parse_kline_envelope(payload: dict[str, Any]) -> KlineEnvelope:
    return KlineEnvelope(
        schema_version=str(payload["schema_version"]),
        event=str(payload["event"]),
        recovery_mode=str(payload["recovery_mode"]),
        emitted_at_ms=int(payload["emitted_at_ms"]),
        stream=parse_stream_descriptor(payload["stream"]),
        engine=parse_engine_health(payload["engine"]),
        kline=parse_kline(_payload_section(payload, "kline")),
    )


def parse_liquidation_envelope(payload: dict[str, Any]) -> LiquidationEnvelope:
    return LiquidationEnvelope(
        schema_version=str(payload["schema_version"]),
        event=str(payload["event"]),
        recovery_mode=str(payload["recovery_mode"]),
        emitted_at_ms=int(payload["emitted_at_ms"]),
        stream=parse_stream_descriptor(payload["stream"]),
        engine=parse_engine_health(payload["engine"]),
        liquidation=parse_liquidation(_payload_section(payload, "liquidation")),
    )


def parse_stream_envelope(payload: dict[str, Any]) -> StreamEnvelope:
    channel = _stream_channel(payload)
    if channel == "orderbook":
        return parse_orderbook_envelope(payload)
    if channel == "trade":
        return parse_trade_envelope(payload)
    if channel == "ticker":
        return parse_ticker_envelope(payload)
    if channel == "kline":
        return parse_kline_envelope(payload)
    if channel == "allLiquidation":
        return parse_liquidation_envelope(payload)
    raise ValueError("unsupported stream payload")


def parse_stream_descriptor(payload: dict[str, Any]) -> StreamDescriptor:
    return StreamDescriptor(
        id=str(payload["id"]),
        exchange=str(payload["exchange"]),
        channel=str(payload["channel"]),
        symbol=str(payload["symbol"]),
        channel_parameter=payload.get("channel_parameter"),
        category=str(payload["category"]),
        market_type=payload.get("market_type"),
        testnet=bool(payload["testnet"]),
    )


def parse_sync_state(payload: dict[str, Any]) -> BookSyncState:
    return BookSyncState(
        status=str(payload["status"]),
        window=SequenceWindow(
            last_applied=_parse_optional_int(payload["window"].get("last_applied")),
            buffered_from=_parse_optional_int(payload["window"].get("buffered_from")),
            buffered_to=_parse_optional_int(payload["window"].get("buffered_to")),
        ),
    )


def parse_engine_health(payload: dict[str, Any]) -> EngineHealth:
    return EngineHealth(
        phase=str(payload["phase"]),
        consecutive_failures=int(payload["consecutive_failures"]),
        successful_reconnects=int(payload["successful_reconnects"]),
        resync_count=int(payload["resync_count"]),
        last_error=payload.get("last_error"),
    )


def parse_orderbook(payload: dict[str, Any]) -> OrderBook:
    return OrderBook(
        exchange=str(payload["exchange"]),
        symbol=str(payload["symbol"]),
        timestamp_ms=int(payload["timestamp_ms"]),
        nonce=_parse_optional_int(payload.get("nonce")),
        sequence=_parse_optional_int(payload.get("sequence")),
        bids=[parse_orderbook_level(level) for level in payload["bids"]],
        asks=[parse_orderbook_level(level) for level in payload["asks"]],
    )


def parse_trade(payload: dict[str, Any]) -> Trade:
    return Trade(
        exchange=str(payload["exchange"]),
        symbol=str(payload["symbol"]),
        trade_id=payload.get("trade_id"),
        timestamp_ms=int(payload["timestamp_ms"]),
        side=payload.get("side"),
        price=Decimal(str(payload["price"])),
        amount=Decimal(str(payload["amount"])),
    )


def parse_ticker(payload: dict[str, Any]) -> Ticker:
    return Ticker(
        exchange=str(payload["exchange"]),
        symbol=str(payload["symbol"]),
        timestamp_ms=int(payload["timestamp_ms"]),
        bid=_parse_optional_decimal(payload.get("bid")),
        ask=_parse_optional_decimal(payload.get("ask")),
        last=_parse_optional_decimal(payload.get("last")),
        base_volume=_parse_optional_decimal(payload.get("base_volume")),
        quote_volume=_parse_optional_decimal(payload.get("quote_volume")),
    )


def parse_kline(payload: dict[str, Any]) -> Kline:
    return Kline(
        exchange=str(payload["exchange"]),
        symbol=str(payload["symbol"]),
        interval=str(payload["interval"]),
        start_ms=int(payload["start_ms"]),
        end_ms=int(payload["end_ms"]),
        timestamp_ms=int(payload["timestamp_ms"]),
        open=Decimal(str(payload["open"])),
        close=Decimal(str(payload["close"])),
        high=Decimal(str(payload["high"])),
        low=Decimal(str(payload["low"])),
        volume=Decimal(str(payload["volume"])),
        turnover=Decimal(str(payload["turnover"])),
        confirm=bool(payload["confirm"]),
    )


def parse_liquidation(payload: dict[str, Any]) -> Liquidation:
    return Liquidation(
        exchange=str(payload["exchange"]),
        symbol=str(payload["symbol"]),
        timestamp_ms=int(payload["timestamp_ms"]),
        side=str(payload["side"]),
        size=Decimal(str(payload["size"])),
        bankruptcy_price=Decimal(str(payload["bankruptcy_price"])),
    )


def parse_orderbook_level(payload: dict[str, Any]) -> OrderBookLevel:
    return OrderBookLevel(
        price=Decimal(str(payload["price"])),
        amount=Decimal(str(payload["amount"])),
    )


def parse_stream_health_summary(payload: dict[str, Any]) -> StreamHealthSummary:
    return StreamHealthSummary(
        ready=bool(payload["ready"]),
        stream=parse_stream_descriptor(payload["stream"]),
        engine=parse_engine_health(payload["engine"]),
        latest_sync=_parse_optional_sync(payload.get("latest_sync")),
        latest_sequence=_parse_optional_int(payload.get("latest_sequence")),
        latest_nonce=_parse_optional_int(payload.get("latest_nonce")),
    )


def _parse_optional_sync(payload: dict[str, Any] | None) -> BookSyncState | None:
    if payload is None:
        return None
    return parse_sync_state(payload)


def _parse_optional_int(value: Any) -> int | None:
    if value is None:
        return None
    return int(value)


def _parse_optional_decimal(value: Any) -> Decimal | None:
    if value is None:
        return None
    return Decimal(str(value))


def _payload_section(payload: dict[str, Any], key: str) -> dict[str, Any]:
    nested = payload.get(key)
    if isinstance(nested, dict):
        return nested
    return payload


def _stream_channel(payload: dict[str, Any]) -> str | None:
    stream = payload.get("stream")
    if isinstance(stream, dict):
        channel = stream.get("channel")
        if channel is not None:
            return str(channel)

    if "book" in payload or "bids" in payload:
        return "orderbook"
    if "trade" in payload or "trade_id" in payload:
        return "trade"
    if "ticker" in payload or "bid" in payload or "ask" in payload or "last" in payload:
        return "ticker"
    if "kline" in payload or "interval" in payload:
        return "kline"
    if "liquidation" in payload or "bankruptcy_price" in payload:
        return "allLiquidation"
    return None
