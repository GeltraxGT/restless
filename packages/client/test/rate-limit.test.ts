import { test } from "node:test";
import assert from "node:assert";
import { WebSocket, WebSocketServer } from "ws";
import { createRestlessServer, type RestlessServer } from "@geltraxgt/restless-server";
import { RestlessClient, type WebSocketImpl } from "../src/index.js";

const WS = WebSocket as unknown as WebSocketImpl;

async function start(server: RestlessServer): Promise<string> {
  const { port } = await server.listen(0);
  return `ws://127.0.0.1:${port}/restless`;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

test("item 3: rate_limited is retryable — throttled actions resolve instead of rejecting, each runs once", async () => {
  const server = createRestlessServer({ rateLimit: { actionsPerSec: 10, burst: 2 } });
  let runs = 0;
  server.action("inc", () => ++runs);
  const url = await start(server);
  const client = new RestlessClient(url, { WebSocketImpl: WS });
  try {
    await client.connect();
    // Bucket at welcome: burst (2) + extra post-welcome burst (2)
    // = 4 tokens; 8 fast actions trip the limit, then drain via
    // retry-with-backoff as tokens refill at 10/s. Results are a
    // permutation of 1..8, not necessarily in call order: a later
    // action can win a refilled token in pass 1 while an earlier
    // one is rejected and only runs on retry. What must hold is
    // exactly-once execution and no lost promise.
    const results = await Promise.all(
      Array.from({ length: 8 }, (_, i) => client.call<number>("inc", { i })),
    );
    assert.deepStrictEqual([...results].sort((a, b) => a - b), [1, 2, 3, 4, 5, 6, 7, 8]);
    assert.strictEqual(runs, 8, "each action ran exactly once");
    assert.strictEqual(client.outboxSize, 0);
  } finally {
    client.close();
    await server.close();
  }
});

test("item 3: a 1000-action outbox flush completes without loss", async () => {
  const server = createRestlessServer({ rateLimit: { actionsPerSec: 500, burst: 200 } });
  let runs = 0;
  server.action("inc", () => ++runs);
  const url = await start(server);
  const client = new RestlessClient(url, { WebSocketImpl: WS });
  try {
    // Queue everything while offline: nothing is sent yet.
    const pending = Array.from({ length: 1000 }, (_, i) =>
      client.call<number>("inc", { i }),
    );
    assert.strictEqual(client.outboxSize, 1000);
    await client.connect();
    const results = await Promise.all(pending);
    assert.strictEqual(results.length, 1000);
    // No loss, no duplication: the results are exactly 1..1000
    // (each execution returns its sequence number). Order is NOT
    // call order — a later action can win a refilled token in the
    // first pass while an earlier one is rejected and only runs on
    // retry — so compare as a set.
    assert.deepStrictEqual(
      [...results].sort((a, b) => a - b),
      Array.from({ length: 1000 }, (_, i) => i + 1),
    );
    assert.strictEqual(runs, 1000, "every action ran exactly once — none lost, none duplicated");
    assert.strictEqual(client.outboxSize, 0);
  } finally {
    client.close();
    await server.close();
  }
});

test("item 3: a 4408 close (hello timeout) is retryable — the client reconnects and connect() resolves", async () => {
  // Raw server, not a Restless server: first connection is closed
  // with 4408 before any welcome; the second answers hello with a
  // well-formed welcome.
  const wss = new WebSocketServer({ port: 0 });
  const port = await new Promise<number>((resolve) => {
    wss.on("listening", () => resolve((wss.address() as { port: number }).port));
  });
  let connections = 0;
  wss.on("connection", (socket) => {
    connections++;
    if (connections === 1) {
      socket.close(4408, "hello timeout");
      return;
    }
    socket.on("message", () => {
      socket.send(JSON.stringify({ type: "welcome", sessionId: "raw-1", seq: 0, resumed: false }));
    });
  });
  const statuses: string[] = [];
  const client = new RestlessClient(`ws://127.0.0.1:${port}/restless`, {
    WebSocketImpl: WS,
    reconnect: { initialDelayMs: 50, maxDelayMs: 200 },
    onStatus: (status) => {
      statuses.push(status);
    },
  });
  try {
    await client.connect();
    assert.ok(client.connected, "connected after the 4408 reconnect");
    assert.strictEqual(connections, 2, "exactly one reconnect after 4408");
    assert.ok(statuses.includes("connected"));
  } finally {
    client.close();
    await new Promise<void>((resolve) => wss.close(() => resolve()));
  }
});

test("item 3: rate_limited retry stops on close() — no timer keeps the process alive", async () => {
  const server = createRestlessServer({ rateLimit: { actionsPerSec: 1, burst: 1 } });
  server.action("inc", () => 1);
  const url = await start(server);
  const client = new RestlessClient(url, { WebSocketImpl: WS });
  try {
    await client.connect();
    // 2 tokens at welcome (burst 1 + extra 1); third action is limited.
    const p1 = client.call("inc", {});
    const p2 = client.call("inc", {});
    const p3 = client.call("inc", {});
    await Promise.all([p1, p2]);
    // p3 is pending a rate-limit retry; closing must reject it
    // (client closed) rather than leave it hanging.
    client.close();
    await assert.rejects(p3, /client closed/);
    await sleep(50);
  } finally {
    await server.close();
  }
});
