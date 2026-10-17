import assert from "node:assert/strict";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import test from "node:test";
import { SidecarClient } from "../dist/index.js";

const ticker = JSON.parse(await readFile(
  new URL("../../python/tests/fixtures/ticker-envelope.json", import.meta.url), "utf8",
));

test("installed EventSource delivers typed SSE events and ignores heartbeats", { timeout: 5000 }, async (t) => {
  const warning = { schema_version: "v1alpha1", event: "warning", skipped: 2, message: "lagged" };
  const server = createServer((req, res) => {
    if (req.url.endsWith("/current")) {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(ticker));
      return;
    }
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.write('event: heartbeat\ndata: {"event":"heartbeat"}\n\n');
    res.write(`event: warning\ndata: ${JSON.stringify(warning)}\n\n`);
    res.write(`event: ticker\ndata: ${JSON.stringify(ticker)}\n\n`);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  let source;
  t.after(async () => {
    source?.close();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });
  const client = new SidecarClient(`http://127.0.0.1:${server.address().port}`);
  assert.deepEqual(await client.currentStream(ticker.stream.id), ticker);
  const events = [];
  await new Promise((resolve, reject) => {
    source = client.streamTickers(ticker.stream.id, (event) => {
      events.push(event);
      if (event.event === "ticker") resolve();
    });
    source.addEventListener("error", () => reject(new Error("SSE connection failed")));
  });
  assert.deepEqual(events, [warning, ticker]);
});
