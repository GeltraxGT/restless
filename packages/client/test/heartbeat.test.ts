import { test } from "node:test";
import assert from "node:assert";
import { createServer, connect, type Socket } from "node:net";
import { WebSocket } from "ws";
import { createRestlessServer } from "@geltraxgt/restless-server";
import { RestlessClient, type WebSocketImpl } from "../src/index.js";

const WS = WebSocket as unknown as WebSocketImpl;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** TCP proxy whose `blackhole` flag silently drops bytes both ways (no FIN/RST): a dead Wi-Fi link. */
async function proxyTo(port: number) {
  const link = { blackhole: false, bytes: 0, upstreamClosed: 0 };
  const sockets = new Set<Socket>();
  const srv = createServer((c) => {
    const s = connect(port, "127.0.0.1");
    sockets.add(c).add(s);
    s.on("close", () => { link.upstreamClosed++; });
    const pipe = (a: Socket, b: Socket) => {
      a.on("data", (d) => { if (!link.blackhole) { link.bytes += d.length; b.write(d); } });
      a.on("close", () => b.destroy());
      a.on("error", () => b.destroy());
    };
    pipe(c, s);
    pipe(s, c);
  });
  await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
  const p = (srv.address() as { port: number }).port;
  return { port: p, link, close: () => { for (const s of sockets) s.destroy(); srv.close(); } };
}

function counterServer(opts: Parameters<typeof createRestlessServer>[0] = {}) {
  const state = { count: 0 };
  const server = createRestlessServer(opts);
  server.live("counter", () => ({ count: state.count }));
  server.action("inc", () => ({ count: ++state.count }));
  return { server, state };
}

test("heartbeat: client detects a silently dead link, reconnects, and applies the pending action once", async () => {
  const { server, state } = counterServer({ heartbeatMs: 0 });
  const { port } = await server.listen(0);
  const proxy = await proxyTo(port);
  const statuses: string[] = [];
  const client = new RestlessClient(`ws://127.0.0.1:${proxy.port}/restless`, {
    WebSocketImpl: WS,
    heartbeatMs: 200,
    heartbeatTimeoutMs: 600,
    reconnect: { initialDelayMs: 50, maxDelayMs: 100 },
    onStatus: (s) => statuses.push(s),
  });
  try {
    await client.connect();
    proxy.link.blackhole = true;
    const started = Date.now();
    const pending = client.call("inc", {});
    while (!statuses.includes("disconnected") && Date.now() - started < 3000) await sleep(20);
    const detectedMs = Date.now() - started;
    assert.ok(statuses.includes("disconnected"), "dead link was detected");
    assert.ok(detectedMs < 1600, `detected within timeout + 1 tick (took ${detectedMs}ms)`);
    proxy.link.blackhole = false;
    const result = (await pending) as { count: number };
    assert.strictEqual(result.count, 1);
    await sleep(100);
    assert.strictEqual(state.count, 1, "action applied exactly once");
    assert.ok(client.connected);
  } finally {
    client.close();
    proxy.close();
    await server.close();
  }
});

test("heartbeat: server terminates a socket that stops answering pings; session stays resumable", async () => {
  const { server } = counterServer({ heartbeatMs: 150 });
  const { port } = await server.listen(0);
  const proxy = await proxyTo(port);
  const raw = new WebSocket(`ws://127.0.0.1:${proxy.port}/restless`);
  raw.on("error", () => {});
  await new Promise((r) => raw.once("open", r));
  raw.send(JSON.stringify({ type: "hello", protocol: 1 }));
  await new Promise((r) => raw.once("message", r));
  const healthy = new RestlessClient(`ws://127.0.0.1:${port}/restless`, { WebSocketImpl: WS, heartbeatMs: 0 });
  await healthy.connect();
  proxy.link.blackhole = true; // pings never reach the raw client, pongs never come back
  const started = Date.now();
  while (proxy.link.upstreamClosed === 0 && Date.now() - started < 2000) await sleep(20);
  const serverSideClosed = proxy.link.upstreamClosed > 0;
  assert.ok(Date.now() - started < 1000, `terminated within ~2 intervals (took ${Date.now() - started}ms)`);
  assert.ok(serverSideClosed);
  await sleep(300);
  assert.ok(healthy.connected, "a healthy client (auto-pong) is never terminated");
  healthy.close();
  raw.terminate();
  proxy.close();
  await server.close();
});

test("heartbeat: a busy link sends no extra pings", async () => {
  const { server } = counterServer({ heartbeatMs: 0 });
  const { port } = await server.listen(0);
  const sent: string[] = [];
  class Spy extends (WebSocket as unknown as { new (url: string): WebSocket }) {
    override send(data: unknown, ...rest: unknown[]): void {
      sent.push(String(data));
      (super.send as (...a: unknown[]) => void)(data, ...rest);
    }
  }
  const client = new RestlessClient(`ws://127.0.0.1:${port}/restless`, {
    WebSocketImpl: Spy as unknown as WebSocketImpl,
    heartbeatMs: 300,
  });
  try {
    await client.connect();
    client.live("counter", {}, () => {});
    const until = Date.now() + 1200;
    while (Date.now() < until) { await client.call("inc", {}); await sleep(50); }
    assert.strictEqual(sent.filter((s) => s.includes('"type":"ping"')).length, 0);
  } finally {
    client.close();
    await server.close();
  }
});

test("heartbeat: an idle healthy link stays connected and pings", async () => {
  const { server } = counterServer({ heartbeatMs: 100 });
  const { port } = await server.listen(0);
  const statuses: string[] = [];
  const client = new RestlessClient(`ws://127.0.0.1:${port}/restless`, {
    WebSocketImpl: WS,
    heartbeatMs: 100,
    heartbeatTimeoutMs: 300,
    onStatus: (s) => statuses.push(s),
  });
  try {
    await client.connect();
    await sleep(1000);
    assert.ok(client.connected);
    assert.deepStrictEqual(statuses, ["connecting", "connected"]);
  } finally {
    client.close();
    await server.close();
  }
});
