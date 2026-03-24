# Bybit Integration

This page is the exchange-specific guide for integrating `ccxt-flux-rs` with Bybit.

Current scope:

- Bybit V5 public market data
- public order book hydration plus stateless market streams
- reconnect and resync-aware recovery
- local sidecar delivery for Python and TypeScript apps

This is the first exchange-specific product surface in the repo.

## Supported Bybit Surface

Exchange API:

- Bybit `V5` public WebSocket market data
- Bybit `V5` REST order book snapshot endpoint

Implemented today:

- `orderbook.{depth}.{symbol}` stream parsing
- `publicTrade.{symbol}` stream parsing
- `tickers.{symbol}` stream parsing
- `kline.{interval}.{symbol}` stream parsing
- `allLiquidation.{symbol}` stream parsing
- REST snapshot bootstrap from `/v5/market/orderbook`
- deterministic hydrated order book state
- reconnect after stream close or parse failure
- local sidecar delivery over HTTP and SSE

Not implemented yet:

- private/authenticated Bybit streams
- order execution
- full native SDK replacement

## Integration Model

Use `ccxt-flux-sidecar` for Bybit public market data.

Keep your existing SDK for:

- REST trading calls
- private endpoints
- auth/session handling

That means:

- `ccxt` users keep `ccxt` for orders
- Bybit native SDK users keep the native SDK for orders
- both groups replace public market-data streaming with the sidecar

Install by surface:

```bash
cargo install ccxt-flux-sidecar --version 0.1.0-alpha.3
pip install ccxt-flux-sidecar==0.1.0a3
npm install @ccxt-flux/sidecar-client@alpha
cargo add ccxt-flux-adapters@0.1.0-alpha.3
cargo add ccxt-flux-core@0.1.0-alpha.3
```

## Start The Sidecar

Spot example:

```bash
RUST_LOG=info ccxt-flux-sidecar \
  --listen 127.0.0.1:9001 \
  --stream bybit:spot:BTCUSDT:orderbook:50 \
  --stream bybit:spot:BTCUSDT:trade \
  --stream bybit:spot:BTCUSDT:ticker \
  --stream bybit:spot:BTCUSDT:kline:5 \
  --stream bybit:linear:BTCUSDT:allLiquidation
```

Linear example:

```bash
RUST_LOG=info ccxt-flux-sidecar \
  --listen 127.0.0.1:9001 \
  --stream bybit:linear:BTCUSDT:orderbook:50
```

YAML example:

```yaml
listen: 127.0.0.1:9001
json_logs: true
streams:
  - bybit:spot:BTCUSDT:orderbook:50
  - bybit:spot:BTCUSDT:trade
  - bybit:spot:BTCUSDT:ticker
  - bybit:spot:BTCUSDT:kline:5
  - bybit:linear:BTCUSDT:allLiquidation
outputs:
  - redis://127.0.0.1:6379/0?stream=ccxt-flux-books
  - unix:///tmp/ccxt-flux.sock
```

```bash
RUST_LOG=info ccxt-flux-sidecar --config ./examples/sidecar/bybit-spot.yaml
```

From a repo checkout:

```bash
RUST_LOG=info cargo run -p ccxt-flux-sidecar -- \
  --listen 127.0.0.1:9001 \
  --stream bybit:spot:BTCUSDT:orderbook:50 \
  --stream bybit:spot:BTCUSDT:trade \
  --stream bybit:spot:BTCUSDT:ticker \
  --stream bybit:spot:BTCUSDT:kline:5 \
  --stream bybit:linear:BTCUSDT:allLiquidation
```

Checked-in example assets:

- [examples/sidecar/bybit-spot.yaml](/Users/rishirandhawa/projects/ccxt-flux-rs/examples/sidecar/bybit-spot.yaml)
- [examples/python/bybit_sidecar_client.py](/Users/rishirandhawa/projects/ccxt-flux-rs/examples/python/bybit_sidecar_client.py)
- [examples/typescript/bybit_sidecar_client.ts](/Users/rishirandhawa/projects/ccxt-flux-rs/examples/typescript/bybit_sidecar_client.ts)

Useful flags:

- `--stream bybit:<category>:<symbol>:orderbook:<depth>`
- `--stream bybit:<category>:<symbol>:trade`
- `--stream bybit:<category>:<symbol>:ticker`
- `--stream bybit:<category>:<symbol>:kline:<interval>`
- `--stream bybit:<category>:<symbol>:allLiquidation`
- `--testnet`
- `--json-logs`
- `--prometheus-listen 127.0.0.1:9000`
- `--capture-file ./captures/bybit-orderbook.jsonl`

Category matters:

- Bybit stream specs are `category + symbol`, not symbol alone.
- `BTCUSDT` under `spot` is a different market from `BTCUSDT` under `linear`.
- Use `bybit:spot:BTCUSDT:...` for spot and `bybit:linear:BTCUSDT:...` for the linear perpetual market. The same rule applies to `inverse` and `option`.

## Sidecar Routes

Service-level routes:

- `GET /health`
- `GET /v1alpha1/streams`

Per-stream routes:

- `GET /v1alpha1/streams/{stream_id}/health`
- `GET /v1alpha1/streams/{stream_id}/current`
- `GET /v1alpha1/streams/{stream_id}/sse`

Transport notes:

- SSE streams emit a `heartbeat` event every 15 seconds for sparse channels like `trade`.
- Current and SSE payloads flatten the market-data fields at the JSON root so direct consumers do not need to unwrap `book`, `trade`, `ticker`, `kline`, or `liquidation`.

## Python + CCXT

Keep `ccxt` for execution. Use the sidecar for live order book, trade, ticker, kline, and liquidation data.

```bash
pip install ccxt-flux-sidecar==0.1.0a3 ccxt
```

```python
import asyncio
import ccxt.async_support as ccxt
from ccxt_flux_sidecar import SidecarClient

async def main():
    exchange = ccxt.bybit()
    client = SidecarClient("http://127.0.0.1:9001")

    streams = await client.list_streams()
    orderbook_stream = next(
        stream.id for stream in streams.streams if stream.channel == "orderbook"
    )
    trade_stream = next(
        stream.id for stream in streams.streams if stream.channel == "trade"
    )
    ticker_stream = next(
        stream.id for stream in streams.streams if stream.channel == "ticker"
    )
    kline_stream = next(
        stream.id for stream in streams.streams if stream.channel == "kline"
    )
    liquidation_stream = next(
        stream.id for stream in streams.streams if stream.channel == "allLiquidation"
    )

    async for event in client.stream_orderbooks(orderbook_stream):
        print("book", event.book.symbol, event.book.sequence)
        break

    async for event in client.stream_trades(trade_stream):
        print("trade", event.trade.symbol, event.trade.price, event.trade.amount)
        break

    async for event in client.stream_tickers(ticker_stream):
        print("ticker", event.ticker.symbol, event.ticker.bid, event.ticker.ask)
        break

    async for event in client.stream_klines(kline_stream):
        print("kline", event.kline.symbol, event.kline.interval, event.kline.close)
        break

    async for event in client.stream_liquidations(liquidation_stream):
        print("allLiquidation", event.liquidation.symbol, event.liquidation.size)
        # keep ccxt for execution
        # await exchange.create_order(...)
        break

asyncio.run(main())
```

## Python + Bybit Native SDK

Keep the native SDK for trading and private APIs. Replace only your public market-data websocket logic.

```bash
pip install ccxt-flux-sidecar==0.1.0a3
```

```python
import asyncio
from ccxt_flux_sidecar import SidecarClient

async def main():
    client = SidecarClient("http://127.0.0.1:9001")
    streams = await client.list_streams()
    orderbook_stream = next(
        stream.id for stream in streams.streams if stream.channel == "orderbook"
    )
    trade_stream = next(
        stream.id for stream in streams.streams if stream.channel == "trade"
    )
    ticker_stream = next(
        stream.id for stream in streams.streams if stream.channel == "ticker"
    )
    kline_stream = next(
        stream.id for stream in streams.streams if stream.channel == "kline"
    )
    liquidation_stream = next(
        stream.id for stream in streams.streams if stream.channel == "allLiquidation"
    )

    async for event in client.stream_orderbooks(orderbook_stream):
        print("book", event.book.bids[0].price, event.book.asks[0].price)
        break

    async for event in client.stream_trades(trade_stream):
        print("trade", event.trade.price, event.trade.amount)
        break

    async for event in client.stream_tickers(ticker_stream):
        print("ticker", event.ticker.bid, event.ticker.ask, event.ticker.last)
        break

    async for event in client.stream_klines(kline_stream):
        print("kline", event.kline.interval, event.kline.open, event.kline.close)
        break

    async for event in client.stream_liquidations(liquidation_stream):
        print("allLiquidation", event.liquidation.side, event.liquidation.size)
        # native Bybit SDK order flow stays unchanged
        break

asyncio.run(main())
```

## TypeScript + CCXT

Keep `ccxt` for execution. Use the sidecar for hydrated public market data.

```bash
npm install @ccxt-flux/sidecar-client@alpha ccxt
```

```ts
import ccxt from "ccxt";
import { SidecarClient } from "@ccxt-flux/sidecar-client";

const exchange = new ccxt.bybit();
const client = new SidecarClient("http://127.0.0.1:9001");
const streams = await client.listStreams();
const orderbookStream = streams.streams.find((stream) => stream.channel === "orderbook");
const tradeStream = streams.streams.find((stream) => stream.channel === "trade");
const tickerStream = streams.streams.find((stream) => stream.channel === "ticker");
const klineStream = streams.streams.find((stream) => stream.channel === "kline");
const liquidationStream = streams.streams.find(
  (stream) => stream.channel === "allLiquidation",
);

if (!orderbookStream || !tradeStream || !tickerStream || !klineStream || !liquidationStream) {
  throw new Error("expected orderbook, trade, ticker, kline, and allLiquidation streams");
}

const bookStream = client.streamOrderbooks(orderbookStream.id, async (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log(event.book.symbol, event.book.sequence);
  // keep ccxt for execution
  // await exchange.createOrder(...)
});

const tradeStreamHandle = client.streamTrades(tradeStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log(event.trade.symbol, event.trade.price, event.trade.amount);
});

const tickerStreamHandle = client.streamTickers(tickerStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log(event.ticker.symbol, event.ticker.bid, event.ticker.ask, event.ticker.last);
});

const klineStreamHandle = client.streamKlines(klineStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log(event.kline.symbol, event.kline.interval, event.kline.close);
});

const liquidationStreamHandle = client.streamLiquidations(liquidationStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log(event.liquidation.symbol, event.liquidation.side, event.liquidation.size);
});

setTimeout(() => {
  bookStream.close();
  tradeStreamHandle.close();
  tickerStreamHandle.close();
  klineStreamHandle.close();
  liquidationStreamHandle.close();
}, 30_000);
```

## TypeScript + Bybit Native SDK

Keep the Bybit SDK for orders and private APIs. Replace only the public market-data path.

```bash
npm install @ccxt-flux/sidecar-client@alpha
```

```ts
import { SidecarClient } from "@ccxt-flux/sidecar-client";

const client = new SidecarClient("http://127.0.0.1:9001");
const streams = await client.listStreams();
const orderbookStream = streams.streams.find((stream) => stream.channel === "orderbook");
const tradeStream = streams.streams.find((stream) => stream.channel === "trade");
const tickerStream = streams.streams.find((stream) => stream.channel === "ticker");
const klineStream = streams.streams.find((stream) => stream.channel === "kline");
const liquidationStream = streams.streams.find(
  (stream) => stream.channel === "allLiquidation",
);

if (!orderbookStream || !tradeStream || !tickerStream || !klineStream || !liquidationStream) {
  throw new Error("expected orderbook, trade, ticker, kline, and allLiquidation streams");
}

const stream = client.streamOrderbooks(orderbookStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log(event.book.bids[0]?.price, event.book.asks[0]?.price);
});

const trades = client.streamTrades(tradeStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log(event.trade.price, event.trade.amount);
});

const tickers = client.streamTickers(tickerStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log(event.ticker.bid, event.ticker.ask, event.ticker.last);
});

const klines = client.streamKlines(klineStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log(event.kline.interval, event.kline.open, event.kline.close);
});

const liquidations = client.streamLiquidations(liquidationStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log(event.liquidation.side, event.liquidation.size);
});

setTimeout(() => {
  stream.close();
  trades.close();
  tickers.close();
  klines.close();
  liquidations.close();
}, 30_000);
```

## Embedded Rust

Use the crates directly when the host service is already in Rust:

```bash
cargo add ccxt-flux-adapters@0.1.0-alpha.3
cargo add ccxt-flux-core@0.1.0-alpha.3
cargo add futures-util
cargo add tokio --features macros,rt-multi-thread
```

```rust
use ccxt_flux_adapters::{BybitAdapter, BybitMarketCategory};
use ccxt_flux_core::prelude::*;
use futures_util::StreamExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut stream = BybitAdapter::new(BybitMarketCategory::Spot, false)
        .subscribe_order_book("BTCUSDT", 50);

    while let Some(update) = stream.next().await {
        let update = update?;
        println!(
            "event={:?} seq={:?} mid={:?}",
            update.event,
            update.book.sequence,
            update.book.mid_price_f64()
        );
    }

    Ok(())
}
```

## Migration Summary

If you use Bybit's native SDK today:

- keep your auth and order code
- delete your custom public order book websocket handling
- consume the sidecar stream instead

If you use `ccxt` today:

- keep your `ccxt` REST and trading calls
- stop depending on `watchOrderBook`-style public order book handling for this path
- consume the sidecar stream instead

## Current Constraints

- The current public product surface is the sidecar, not embedded Python or Node bindings.
- Bybit support is public market data only.
- The current sidecar schema is `v1alpha1`, so the contract is usable but not frozen.
- The current hardening follows the documented Bybit V5 public order book behavior; public docs do not expose a checksum field for this stream.

## Related Docs

- [README.md](/Users/rishirandhawa/projects/ccxt-flux-rs/README.md)
- [PRODUCT_SURFACE.md](/Users/rishirandhawa/projects/ccxt-flux-rs/docs/PRODUCT_SURFACE.md)
- [OPERATIONS.md](/Users/rishirandhawa/projects/ccxt-flux-rs/docs/OPERATIONS.md)
- [clients/python](/Users/rishirandhawa/projects/ccxt-flux-rs/clients/python)
- [clients/typescript](/Users/rishirandhawa/projects/ccxt-flux-rs/clients/typescript)
