# TypeScript Client

Thin TypeScript client for the versioned `ccxt-flux-sidecar` HTTP/SSE surface.

For the full Bybit integration flow, see [docs/exchanges/BYBIT.md](/Users/rishirandhawa/projects/ccxt-flux-rs/docs/exchanges/BYBIT.md).

Published on npm:

```bash
npm install @ccxt-flux/sidecar-client@alpha
```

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
