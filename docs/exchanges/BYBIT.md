# Bybit Integration

This page is the exchange-specific guide for integrating `ccxt-flux-rs` with Bybit.

Current scope:

- Bybit V5 public market data
- public order book hydration
- reconnect and resync-aware recovery
- local sidecar delivery for Python and TypeScript apps

This is the first exchange-specific product surface in the repo.

## Supported Bybit Surface

Exchange API:

- Bybit `V5` public WebSocket market data
- Bybit `V5` REST order book snapshot endpoint

Implemented today:

- `orderbook.{depth}.{symbol}` stream parsing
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
- both groups replace public order book streaming with the sidecar

## Start The Sidecar

Spot example:

```bash
RUST_LOG=info cargo run -p ccxt-flux-sidecar -- \
  --listen 127.0.0.1:9001 \
  --stream bybit:spot:BTCUSDT:orderbook:50
```

Linear example:

```bash
RUST_LOG=info cargo run -p ccxt-flux-sidecar -- \
  --listen 127.0.0.1:9001 \
  --stream bybit:linear:BTCUSDT:orderbook:50
```

Useful flags:

- `--stream bybit:<category>:<symbol>:orderbook:<depth>`
- `--testnet`
- `--json-logs`
- `--prometheus-listen 127.0.0.1:9000`
- `--capture-file ./captures/bybit-orderbook.jsonl`

## Sidecar Routes

Service-level routes:

- `GET /health`
- `GET /v1alpha1/streams`

Per-stream routes:

- `GET /v1alpha1/streams/{stream_id}/health`
- `GET /v1alpha1/streams/{stream_id}/current`
- `GET /v1alpha1/streams/{stream_id}/sse`

Compatibility aliases for the primary configured Bybit stream:

- `GET /v1/bybit/orderbook/current`
- `GET /v1/bybit/orderbook/sse`

## Python + CCXT

Keep `ccxt` for execution. Use the sidecar for the live book.

```python
import asyncio
import ccxt.async_support as ccxt
from ccxt_flux_sidecar import SidecarClient

async def main():
    exchange = ccxt.bybit()
    client = SidecarClient("http://127.0.0.1:9001")

    streams = await client.list_streams()
    stream_id = streams.streams[0].id

    async for event in client.stream_orderbooks(stream_id):
        book = event.book
        print(book.symbol, book.sequence)
        # keep ccxt for execution
        # await exchange.create_order(...)

asyncio.run(main())
```

## Python + Bybit Native SDK

Keep the native SDK for trading and private APIs. Replace only your public order book websocket logic.

```python
import asyncio
from ccxt_flux_sidecar import SidecarClient

async def main():
    client = SidecarClient("http://127.0.0.1:9001")
    streams = await client.list_streams()
    stream_id = streams.streams[0].id

    async for event in client.stream_orderbooks(stream_id):
        print(event.book.bids[0].price, event.book.asks[0].price)
        # native Bybit SDK order flow stays unchanged

asyncio.run(main())
```

## TypeScript + CCXT

Keep `ccxt` for execution. Use the sidecar for hydrated public market data.

```ts
import ccxt from "ccxt";
import { SidecarClient } from "@ccxt-flux/sidecar-client";

const exchange = new ccxt.bybit();
const client = new SidecarClient("http://127.0.0.1:9001");
const streams = await client.listStreams();
const streamId = streams.streams[0].id;

const stream = client.streamOrderbooks(streamId, async (event) => {
  console.log(event.book.symbol, event.book.sequence);
  // keep ccxt for execution
  // await exchange.createOrder(...)
});

setTimeout(() => stream.close(), 30_000);
```

## TypeScript + Bybit Native SDK

Keep the Bybit SDK for orders and private APIs. Replace only the public market-data path.

```ts
import { SidecarClient } from "@ccxt-flux/sidecar-client";

const client = new SidecarClient("http://127.0.0.1:9001");
const streams = await client.listStreams();
const streamId = streams.streams[0].id;

const stream = client.streamOrderbooks(streamId, (event) => {
  console.log(event.book.bids[0]?.price, event.book.asks[0]?.price);
});

setTimeout(() => stream.close(), 30_000);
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
