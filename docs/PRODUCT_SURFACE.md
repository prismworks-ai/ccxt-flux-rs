# Product Surface

`ccxt-flux-rs` should be consumed first as a local sidecar service, not as an embedded binding.

That gives the project a usable surface for:

- Python apps using `ccxt`
- TypeScript apps using `ccxt`
- Python apps using Bybit's native SDK
- TypeScript apps using Bybit's native SDK

Exchange-specific integration pages:

- [docs/exchanges/BYBIT.md](/Users/rishirandhawa/projects/ccxt-flux-rs/docs/exchanges/BYBIT.md)

The core idea is stable:

- Rust owns public market-data streaming, hydration, replayability, and recovery
- the host app keeps its existing SDK for REST, auth, and order execution

## First Supported Product Surface

The first product surface is a local sidecar process with a versioned API and a stream registry.

Current scope:

- multiple configured streams per process
- one implemented exchange today: Bybit public market data
- service-level health
- stream discovery
- per-stream point-in-time current event access
- per-stream SSE updates
- optional Redis Stream fanout
- optional Unix socket JSONL fanout

This is still intentionally narrow. The registry/API shape is meant to scale before the exchange count scales.

## Sidecar Contract

Install the published sidecar binary:

```bash
cargo install ccxt-flux-sidecar --version 0.1.0-alpha.3
```

Process startup:

```bash
ccxt-flux-sidecar \
  --listen 127.0.0.1:9001 \
  --stream bybit:spot:BTCUSDT:orderbook:50 \
  --stream bybit:spot:BTCUSDT:trade \
  --stream bybit:spot:BTCUSDT:ticker \
  --stream bybit:spot:BTCUSDT:kline:5 \
  --stream bybit:linear:BTCUSDT:allLiquidation \
  --stream bybit:linear:ETHUSDT:orderbook:200 \
  --output redis://127.0.0.1:6379/0?stream=ccxt-flux-books \
  --output unix:///tmp/ccxt-flux.sock
```

Category matters:

- Bybit streams are configured by `category + symbol`.
- The same symbol string can refer to different markets in different categories. `bybit:spot:BTCUSDT:orderbook:50` and `bybit:linear:BTCUSDT:orderbook:50` are different subscriptions.
- Choose `spot`, `linear`, `inverse`, or `option` to match the actual instrument you want.

YAML startup:

```yaml
listen: 127.0.0.1:9001
json_logs: true
prometheus_listen: 127.0.0.1:9000
reconnect_delay_ms: 500
reconnect_max_delay_ms: 2000
streams:
  - bybit:spot:BTCUSDT:orderbook:50
  - bybit:spot:BTCUSDT:trade
  - bybit:spot:BTCUSDT:ticker
  - bybit:spot:BTCUSDT:kline:5
  - bybit:linear:BTCUSDT:allLiquidation
  - bybit:linear:ETHUSDT:orderbook:200
outputs:
  - redis://127.0.0.1:6379/0?stream=ccxt-flux-books
  - unix:///tmp/ccxt-flux.sock
```

```bash
ccxt-flux-sidecar --config ./sidecar.yaml
```

From a repo checkout:

```bash
cargo run -p ccxt-flux-sidecar -- --config ./sidecar.yaml
```

Checked-in package-oriented examples:

- [examples/sidecar/bybit-spot.yaml](/Users/rishirandhawa/projects/ccxt-flux-rs/examples/sidecar/bybit-spot.yaml)
- [examples/python/bybit_sidecar_client.py](/Users/rishirandhawa/projects/ccxt-flux-rs/examples/python/bybit_sidecar_client.py)
- [examples/typescript/bybit_sidecar_client.ts](/Users/rishirandhawa/projects/ccxt-flux-rs/examples/typescript/bybit_sidecar_client.ts)

Routes:

- `GET /health`
- `GET /v1alpha1/streams`
- `GET /v1alpha1/streams/{stream_id}/health`
- `GET /v1alpha1/streams/{stream_id}/current`
- `GET /v1alpha1/streams/{stream_id}/sse`

Optional sidecar fanout sinks:

- `redis://<host>:<port>/<db>?stream=<stream-name>` publishes one `XADD` entry per envelope with `stream_id`, `event`, and `payload` fields
- `unix:///path/to/socket` publishes one JSON object per line to each connected Unix socket client

### `GET /health`

Use this to decide whether the service has enough live streams to trust.

Response shape:

```json
{
  "schema_version": "v1alpha1",
  "service": "ccxt-flux-sidecar",
  "total_streams": 2,
  "ready_streams": 1,
  "streams": [
    {
      "ready": true,
      "stream": {
        "id": "bybit-spot-btcusdt-orderbook-50",
        "exchange": "bybit",
        "channel": "orderbook",
        "symbol": "BTCUSDT",
        "channel_parameter": "50",
        "category": "spot",
        "market_type": "Spot",
        "testnet": false
      }
    }
  ]
}
```

### `GET /v1alpha1/streams`

Use this to discover stream ids instead of hardcoding them.

### `GET /v1alpha1/streams/{stream_id}/current`

Use this for the latest event on the configured stream. Order book streams return hydrated book envelopes. Trade, ticker, kline, and allLiquidation streams return their matching stateless envelopes. The market-data fields are flattened at the root of the JSON payload instead of being nested under `book`, `trade`, `ticker`, `kline`, or `liquidation`.

If the sidecar has not reached a live state yet, it returns `503`.

### `GET /v1alpha1/streams/{stream_id}/sse`

Use this for continuous updates. Order book streams emit `bootstrap` and `update` events. Trade streams emit `trade` events. Ticker streams emit `ticker` events. Kline streams emit `kline` events. Liquidation streams emit `allLiquidation` events. Every SSE stream also emits a `heartbeat` event every 15 seconds to keep sparse connections alive.

Event shape:

```json
{
  "schema_version": "v1alpha1",
  "event": "update",
  "recovery_mode": "startup",
  "emitted_at_ms": 1716863719031,
  "stream": {
    "id": "bybit-spot-btcusdt-orderbook-50",
    "exchange": "bybit",
    "channel": "orderbook",
    "symbol": "BTCUSDT",
    "channel_parameter": "50",
    "category": "spot",
    "market_type": "Spot",
    "testnet": false
  },
  "decision": "Applied",
  "sync": {
    "status": "Live",
    "window": {
      "last_applied": 1432604333,
      "buffered_from": null,
      "buffered_to": null
    }
  },
  "engine": {
    "phase": "Live",
    "consecutive_failures": 0,
    "successful_reconnects": 1,
    "resync_count": 0,
    "last_error": null
  },
  "exchange": "bybit",
  "symbol": "BTCUSDT",
  "timestamp_ms": 1716863718905,
  "nonce": 230704,
  "sequence": 1432604333,
  "bids": [
    { "price": "65485.47", "amount": "47.081829" }
  ],
  "asks": [
    { "price": "65557.7", "amount": "16.606555" }
  ]
}
```

## Python Integration

### Python + CCXT

Use `ccxt` for orders and REST.
Use `ccxt-flux-sidecar` for market data.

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
    stream_id = (await client.list_streams()).streams[0].id

    async for event in client.stream_orderbooks(stream_id):
        book = event.book
        # strategy logic here
        # keep ccxt for execution
        # await exchange.create_order(...)
        print(book.symbol, book.sequence)

asyncio.run(main())
```

### Python + Bybit Native SDK

Same pattern, except the app keeps Bybit's SDK for trading and private endpoints.

The migration is smaller:

- remove custom public order book websocket code
- consume sidecar updates instead
- leave the existing Bybit order path unchanged

## TypeScript Integration

### TypeScript + CCXT

```bash
npm install @ccxt-flux/sidecar-client@alpha ccxt
```

```ts
import ccxt from "ccxt";
import { SidecarClient } from "@ccxt-flux/sidecar-client";

const exchange = new ccxt.bybit();
const client = new SidecarClient("http://127.0.0.1:9001");
const streamId = (await client.listStreams()).streams[0].id;
const stream = client.streamOrderbooks(streamId, async (event) => {
  if (event.event === "warning") {
    return;
  }
  const book = event.book;
  // strategy logic here
  // keep ccxt for execution
  console.log(book.symbol, book.sequence);
});
```

### TypeScript + Bybit Native SDK

Keep the native SDK for orders/private APIs.
Replace public market-data streaming with the sidecar.

## Why Sidecar First

This is the right first surface because it:

- works across Python and TypeScript immediately
- avoids FFI packaging and runtime coupling first
- keeps the Rust engine isolated and testable
- lets app teams adopt only the market-data layer

## Later Product Surfaces

Current thin published clients now exist in:

- [clients/python](/Users/rishirandhawa/projects/ccxt-flux-rs/clients/python)
- [clients/typescript](/Users/rishirandhawa/projects/ccxt-flux-rs/clients/typescript)

After the sidecar contract is stable, add:

1. richer typed models and helper ergonomics around the current Python package
2. richer typed models and helper ergonomics around the current TypeScript package
3. only then embedded bindings:
   - PyO3 for Python
   - `napi-rs` for Node.js

The sidecar contract should stay valid even after bindings exist.

## Embedded Rust Surface

For Rust-first consumers, the new ergonomic path is now:

```bash
cargo add ccxt-flux-adapters@0.1.0-alpha.3
cargo add ccxt-flux-core@0.1.0-alpha.3
cargo add futures-util
cargo add tokio --features macros,rt-multi-thread
```

```rust
use ccxt_flux_adapters::{BybitAdapter, BybitEngine, BybitMarketCategory};
use ccxt_flux_core::prelude::*;
use futures_util::StreamExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine: BybitEngine = BybitAdapter::new(BybitMarketCategory::Spot, false).into_engine();
    let mut stream = engine.managed_order_book_stream(
        BybitAdapter::new(BybitMarketCategory::Spot, false)
            .order_book_subscription("BTCUSDT", 50),
        ccxt_flux_adapters::default_order_book_hydrator,
        ReconnectPolicy::default(),
    );

    while let Some(update) = stream.next().await {
        let update = update?;
        let _mid = update.book.mid_price_f64();
    }

    Ok(())
}
```
