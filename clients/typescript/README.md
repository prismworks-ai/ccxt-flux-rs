# TypeScript Client

Thin TypeScript client for the versioned `ccxt-flux-sidecar` HTTP/SSE surface.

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
  --stream bybit:spot:BTCUSDT:orderbook:50
```

Checked-in package-oriented example:

- [examples/typescript/bybit_sidecar_client.ts](/Users/rishirandhawa/projects/ccxt-flux-rs/examples/typescript/bybit_sidecar_client.ts)

Example:

```ts
import { SidecarClient } from "@ccxt-flux/sidecar-client";

const client = new SidecarClient("http://127.0.0.1:9001");
const streams = await client.listStreams();
const streamId = streams.streams[0].id;

console.log(await client.streamHealth(streamId));

const stream = client.streamOrderbooks(streamId, (event) => {
  console.log(event.book.symbol, event.book.sequence);
});

setTimeout(() => stream.close(), 30_000);
```
