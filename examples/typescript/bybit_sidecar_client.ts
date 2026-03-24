import { SidecarClient } from "@ccxt-flux/sidecar-client";

const client = new SidecarClient("http://127.0.0.1:9001");
const streamId = (await client.listStreams()).streams[0].id;

console.log(await client.streamHealth(streamId));

const stream = client.streamOrderbooks(streamId, (event) => {
  if (event.event === "warning") {
    console.warn(event.message);
    return;
  }

  const topBid = event.book.bids[0];
  const topAsk = event.book.asks[0];
  console.log(
    event.event,
    event.book.symbol,
    event.book.sequence,
    topBid?.price,
    topAsk?.price,
  );
});

setTimeout(() => stream.close(), 30_000);
