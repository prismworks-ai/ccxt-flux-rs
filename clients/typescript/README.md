# TypeScript Client

Thin TypeScript client for the versioned `ccxt-flux-sidecar` HTTP/SSE surface.

Requires Node.js 22.12 or later. Development installs use `npm ci`; `npm test` builds the client and verifies HTTP/SSE behavior against a local server.

For the full Bybit integration flow, see [docs/exchanges/BYBIT.md](/Users/rishirandhawa/projects/ccxt-flux-rs/docs/exchanges/BYBIT.md).

Published on npm:

```bash
npm install @ccxt-flux/sidecar-client@alpha
```

Run the published sidecar binary locally:

```bash
cargo install ccxt-flux-sidecar --version 0.1.0-alpha.3
ccxt-flux-sidecar \
  --listen 127.0.0.1:9001 \
  --stream bybit:spot:BTCUSDT:orderbook:50 \
  --stream bybit:spot:BTCUSDT:trade \
  --stream bybit:spot:BTCUSDT:ticker \
  --stream bybit:spot:BTCUSDT:kline:5 \
  --stream bybit:linear:BTCUSDT:allLiquidation
```

Category matters:

- Stream specs are `category + symbol`.
- `bybit:spot:BTCUSDT:...` and `bybit:linear:BTCUSDT:...` are different markets.

Checked-in package-oriented example:

- [examples/typescript/bybit_sidecar_client.ts](/Users/rishirandhawa/projects/ccxt-flux-rs/examples/typescript/bybit_sidecar_client.ts)
- the client ignores transport-only `heartbeat` events for you

Example:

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

console.log(await client.streamHealth(orderbookStream.id));
console.log(await client.streamHealth(tradeStream.id));
console.log(await client.streamHealth(tickerStream.id));
console.log(await client.streamHealth(klineStream.id));
console.log(await client.streamHealth(liquidationStream.id));

const bookStream = client.streamOrderbooks(orderbookStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log("book", event.book.symbol, event.book.sequence);
});

const tradeStreamHandle = client.streamTrades(tradeStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log("trade", event.trade.symbol, event.trade.price, event.trade.amount);
});

const tickerStreamHandle = client.streamTickers(tickerStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log("ticker", event.ticker.symbol, event.ticker.bid, event.ticker.ask);
});

const klineStreamHandle = client.streamKlines(klineStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log("kline", event.kline.symbol, event.kline.interval, event.kline.close);
});

const liquidationStreamHandle = client.streamLiquidations(liquidationStream.id, (event) => {
  if (event.event === "warning") {
    return;
  }
  console.log(
    "allLiquidation",
    event.liquidation.symbol,
    event.liquidation.side,
    event.liquidation.size,
  );
});

setTimeout(() => {
  bookStream.close();
  tradeStreamHandle.close();
  tickerStreamHandle.close();
  klineStreamHandle.close();
  liquidationStreamHandle.close();
}, 30_000);
```
