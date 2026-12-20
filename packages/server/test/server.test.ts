import { test } from "node:test";
import assert from "node:assert";
import { createServer, get } from "node:http";
import { inflateSync } from "node:zlib";
import { WebSocket } from "ws";
import { applyPatch, type ServerFrame } from "@geltraxgt/restless-protocol";
import {
  createRestlessServer,
  expressAdapter,
  fastifyAdapter,
  type RestlessServer,
} from "../src/index.js";

/* Raw frame-level client for conformance checks. */
class Raw {
  frames: ServerFrame[] = [];
  private waiters: { pred: (f: ServerFrame) => boolean; resolve: (f: ServerFrame) => void }[] = [];
  private ws: WebSocket;

  constructor(url: string) {
    this.ws = new WebSocket(url);
    this.ws.on("message", (raw) => {
      const frame = JSON.parse(raw.toString()) as ServerFrame;
      this.frames.push(frame);
      this.waiters = this.waiters.filter((w) => {
        if (w.pred(frame)) {
          w.resolve(frame);
          return false;
        }
        return true;
      });
    });
  }

  async open(): Promise<void> {
    await new Promise<void>((resolve, reject) => {
      this.ws.once("open", resolve);
      this.ws.once("error", reject);
    });
  }

  send(frame: unknown): void {
    this.ws.send(JSON.stringify(frame));
  }

  waitFor(pred: (f: ServerFrame) => boolean, what = "frame"): Promise<ServerFrame> {
    const existing = this.frames.find(pred);
    if (existing) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`timed out waiting for ${what}; got ${JSON.stringify(this.frames)}`)), 3000);
      this.waiters.push({
        pred,
        resolve: (f) => {
          clearTimeout(timer);
          resolve(f);
        },
      });
    });
  }

  async hello(extra: Record<string, unknown> = {}): Promise<ServerFrame> {
    this.send({ type: "hello", protocol: 1, ...extra });
    return this.waitFor((f) => f.type === "welcome" || f.type === "error", "welcome");
  }

  close(): void {
    this.ws.terminate();
  }
}

async function withServer(
  server: RestlessServer,
  fn: (url: string, port: number) => Promise<void>,
): Promise<void> {
  const { port } = await server.listen(0);
  try {
    await fn(`ws://127.0.0.1:${port}/restless`, port);
  } finally {
    await server.close();
  }
}

function taskServer(opts: Parameters<typeof createRestlessServer>[0] = {}) {
  const state = { tasks: [] as { id: number; title: string; done: boolean }[], nextId: 1, creates: 0 };
  const server = createRestlessServer(opts);
  server.live("tasks", () => state.tasks);
  server.action("createTask", (args: { title: string }) => {
    state.creates++;
    const task = { id: state.nextId++, title: args.title, done: false };
    state.tasks.push(task);
    return task;
  });
  return { server, state };
}

test("conformance: welcome, snapshot, diff-before-ack, monotonic seq, exact shapes", async () => {
  const { server } = taskServer();
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    const welcome = await raw.hello();
    assert.deepStrictEqual(Object.keys(welcome).sort(), ["resumed", "seq", "sessionId", "type"]);
    assert.strictEqual(welcome.type === "welcome" && welcome.resumed, false);
    assert.strictEqual(welcome.type === "welcome" && welcome.seq, 0);

    raw.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    const snapshot = await raw.waitFor((f) => f.type === "snapshot");
    assert.deepStrictEqual(Object.keys(snapshot).sort(), ["args", "data", "id", "query", "seq", "type"]);
    assert.deepStrictEqual(snapshot.type === "snapshot" && snapshot.data, []);

    raw.send({ type: "ping", t: 123 });
    const pong = await raw.waitFor((f) => f.type === "pong");
    assert.deepStrictEqual(pong, { type: "pong", t: 123 });

    raw.send({ type: "action", id: "a1", name: "createTask", args: { title: "hi" }, idempotencyKey: "k1" });
    const ack = await raw.waitFor((f) => f.type === "ack");
    assert.deepStrictEqual(Object.keys(ack).sort(), ["id", "result", "seq", "type"]);
    assert.deepStrictEqual(ack.type === "ack" && ack.result, { id: 1, title: "hi", done: false });

    const types = raw.frames.map((f) => f.type);
    assert.ok(types.indexOf("diff") > types.indexOf("snapshot"), "diff after snapshot");
    assert.ok(types.indexOf("diff") < types.indexOf("ack"), "diff before ack");
    const diffFrame = raw.frames.find((f) => f.type === "diff");
    assert.deepStrictEqual(
      diffFrame && diffFrame.type === "diff" && applyPatch([], diffFrame.patch),
      [{ id: 1, title: "hi", done: false }],
    );
    const seqs = raw.frames.flatMap((f) => ("seq" in f ? [f.seq] : []));
    assert.deepStrictEqual(seqs, [...seqs].sort((a, b) => a - b), "seq monotonic");
    assert.strictEqual(new Set(seqs).size, seqs.length, "seq unique per data frame");
    raw.close();
  });
});

test("auth: bad token unauthorized, wrong protocol version, hello required, bad frame", async () => {
  const { server } = taskServer({ auth: (token) => (token === "good" ? { id: "u1" } : null) });
  await withServer(server, async (url) => {
    const bad = new Raw(url);
    await bad.open();
    const rejected = await bad.hello({ token: "nope" });
    assert.strictEqual(rejected.type === "error" && rejected.code, "unauthorized");
    bad.close();

    const old = new Raw(url);
    await old.open();
    old.send({ type: "hello", protocol: 99, token: "good" });
    const version = await old.waitFor((f) => f.type === "error");
    assert.strictEqual(version.type === "error" && version.code, "version");
    old.close();

    const eager = new Raw(url);
    await eager.open();
    eager.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    const early = await eager.waitFor((f) => f.type === "error");
    assert.strictEqual(early.type === "error" && early.code, "bad_request");
    eager.send({ type: "action", id: "a1", name: "createTask", args: {} }); // no idempotencyKey
    await eager.hello({ token: "good" });
    const malformed = await eager.waitFor(
      (f) => f.type === "error" && f.code === "bad_request" && f !== early,
      "malformed action error",
    );
    assert.ok(malformed);
    eager.close();
  });
});

test("authorize forbidden + unknown query/action not_found", async () => {
  const server = createRestlessServer({ auth: () => ({ id: "u1", role: "viewer" }) });
  server.live("secret", () => 42, {
    authorize: (ctx) => (ctx.user as { role: string }).role === "admin",
  });
  server.action("wipe", () => "wiped", { authorize: () => false });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello({ token: "x" });
    raw.send({ type: "subscribe", id: "s1", query: "secret", args: {} });
    const forbiddenSub = await raw.waitFor((f) => f.type === "error" && f.id === "s1");
    assert.strictEqual(forbiddenSub.type === "error" && forbiddenSub.code, "forbidden");

    raw.send({ type: "subscribe", id: "s2", query: "nope", args: {} });
    const notFound = await raw.waitFor((f) => f.type === "error" && f.id === "s2");
    assert.strictEqual(notFound.type === "error" && notFound.code, "not_found");

    raw.send({ type: "action", id: "a1", name: "wipe", args: {}, idempotencyKey: "k1" });
    const forbiddenAction = await raw.waitFor((f) => f.type === "error" && f.id === "a1");
    assert.strictEqual(forbiddenAction.type === "error" && forbiddenAction.code, "forbidden");

    raw.send({ type: "action", id: "a2", name: "nope", args: {}, idempotencyKey: "k2" });
    const notFoundAction = await raw.waitFor((f) => f.type === "error" && f.id === "a2");
    assert.strictEqual(notFoundAction.type === "error" && notFoundAction.code, "not_found");
    raw.close();
  });
});

test("idempotency: duplicate key returns original result, handler runs once", async () => {
  const { server, state } = taskServer({ auth: () => ({ id: "u1" }) });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello({ token: "x" });
    raw.send({ type: "action", id: "a1", name: "createTask", args: { title: "once" }, idempotencyKey: "same" });
    const ack1 = await raw.waitFor((f) => f.type === "ack" && f.id === "a1");
    raw.send({ type: "action", id: "a2", name: "createTask", args: { title: "twice?" }, idempotencyKey: "same" });
    const ack2 = await raw.waitFor((f) => f.type === "ack" && f.id === "a2");
    assert.strictEqual(state.creates, 1);
    assert.deepStrictEqual(ack1.type === "ack" && ack1.result, ack2.type === "ack" && ack2.result);
    assert.strictEqual(state.tasks.length, 1);
    raw.close();
  });
});

test("resume: replay buffered diffs after disconnect (legacy id-only resume)", async () => {
  const { server, state } = taskServer({ allowLegacyIdResume: true });
  await withServer(server, async (url) => {
    const first = new Raw(url);
    await first.open();
    const welcome = await first.hello();
    assert.strictEqual(welcome.type, "welcome");
    const sessionId = welcome.type === "welcome" ? welcome.sessionId : "";
    first.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    const snapshot = await first.waitFor((f) => f.type === "snapshot");
    const lastSeq = snapshot.type === "snapshot" ? snapshot.seq : 0;
    first.close();
    await new Promise((r) => setTimeout(r, 50));

    state.tasks.push({ id: 1, title: "while away", done: false });
    await server.publish();
    state.tasks.push({ id: 2, title: "also away", done: true });
    await server.publish();

    const second = new Raw(url);
    await second.open();
    const welcome2 = await second.hello({ sessionId, lastSeq });
    assert.strictEqual(welcome2.type === "welcome" && welcome2.resumed, true);
    assert.strictEqual(welcome2.type === "welcome" && welcome2.sessionId, sessionId);
    await second.waitFor((f) => f.type === "diff" && f.seq === lastSeq + 2, "second replayed diff");
    const diffs = second.frames.filter((f) => f.type === "diff");
    assert.strictEqual(diffs.length, 2);
    let data: unknown = [];
    for (const d of diffs) if (d.type === "diff") data = applyPatch(data, d.patch);
    assert.deepStrictEqual(data, state.tasks);
    second.close();
  });
});

test("resume impossible when ring buffer no longer covers lastSeq", async () => {
  const { server, state } = taskServer({ resumeBufferSize: 1, allowLegacyIdResume: true });
  await withServer(server, async (url) => {
    const first = new Raw(url);
    await first.open();
    const welcome = await first.hello();
    const sessionId = welcome.type === "welcome" ? welcome.sessionId : "";
    first.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    const snapshot = await first.waitFor((f) => f.type === "snapshot");
    const lastSeq = snapshot.type === "snapshot" ? snapshot.seq : 0;
    first.close();
    await new Promise((r) => setTimeout(r, 50));
    for (let i = 0; i < 3; i++) {
      state.tasks.push({ id: i, title: `t${i}`, done: false });
      await server.publish();
    }
    const second = new Raw(url);
    await second.open();
    const welcome2 = await second.hello({ sessionId, lastSeq });
    assert.strictEqual(welcome2.type === "welcome" && welcome2.resumed, false);
    assert.notStrictEqual(welcome2.type === "welcome" && welcome2.sessionId, sessionId);
    // Fresh subscribe gets a snapshot with current state.
    second.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    const snap2 = await second.waitFor((f) => f.type === "snapshot");
    assert.deepStrictEqual(snap2.type === "snapshot" && snap2.data, state.tasks);
    second.close();
  });
});

/** Open a session with an extended hello (so welcome carries resumeToken) and subscribe. */
async function openSession(url: string, extra: Record<string, unknown> = {}) {
  const raw = new Raw(url);
  await raw.open();
  const welcome = await raw.hello({ capabilities: {}, ...extra });
  assert.strictEqual(welcome.type, "welcome");
  const w = welcome as Extract<ServerFrame, { type: "welcome" }>;
  raw.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
  const snap = await raw.waitFor((f) => f.type === "snapshot");
  return { raw, sessionId: w.sessionId, resumeToken: w.resumeToken as string, lastSeq: (snap as { seq: number }).seq };
}

test("resume with the right resumeToken replays missed diffs", async () => {
  const { server, state } = taskServer();
  await withServer(server, async (url) => {
    const v = await openSession(url);
    assert.ok(v.resumeToken, "extended welcome carries resumeToken");
    v.raw.close();
    await new Promise((r) => setTimeout(r, 50));
    state.tasks.push({ id: 1, title: "away", done: false });
    await server.publish();
    const again = new Raw(url);
    await again.open();
    const w = await again.hello({ sessionId: v.sessionId, lastSeq: v.lastSeq, resumeToken: v.resumeToken, capabilities: {} });
    assert.strictEqual(w.type === "welcome" && w.resumed, true);
    await again.waitFor((f) => f.type === "diff", "replayed diff");
    again.close();
  });
});

test("security: sessionId alone cannot take over a session", async () => {
  const { server, state } = taskServer();
  await withServer(server, async (url) => {
    const victim = await openSession(url);
    state.tasks.push({ id: 1, title: "private", done: false });
    await server.publish();
    await victim.raw.waitFor((f) => f.type === "diff");

    const attacker = new Raw(url);
    await attacker.open();
    const w = await attacker.hello({ sessionId: victim.sessionId, lastSeq: 0 });
    assert.strictEqual(w.type === "welcome" && w.resumed, false);
    assert.notStrictEqual(w.type === "welcome" && w.sessionId, victim.sessionId);
    await new Promise((r) => setTimeout(r, 100));
    assert.ok(!attacker.frames.some((f) => f.type === "diff" || f.type === "snapshot"), "no replay to attacker");
    // Victim keeps its socket and keeps receiving updates.
    state.tasks.push({ id: 2, title: "still mine", done: false });
    await server.publish();
    await victim.raw.waitFor((f) => f.type === "diff" && f.seq > victim.lastSeq + 1, "victim still live");
    attacker.close();
    victim.raw.close();
  });
});

test("security: a wrong resumeToken gets a fresh session", async () => {
  const { server } = taskServer();
  await withServer(server, async (url) => {
    const victim = await openSession(url);
    victim.raw.close();
    await new Promise((r) => setTimeout(r, 50));
    const attacker = new Raw(url);
    await attacker.open();
    const w = await attacker.hello({ sessionId: victim.sessionId, lastSeq: victim.lastSeq, resumeToken: "x".repeat(36), capabilities: {} });
    // sessionId and token point at different sessions (token unknown): fresh, not resumed.
    assert.ok(w.type === "error" || (w.type === "welcome" && w.resumed === false && w.sessionId !== victim.sessionId));
    attacker.close();
  });
});

test("security: the right token but a different user gets a fresh session", async () => {
  const users: Record<string, { id: string }> = { a: { id: "alice" }, b: { id: "bob" } };
  const { server } = taskServer({ auth: (t) => (t ? users[t] : null) });
  await withServer(server, async (url) => {
    const alice = await openSession(url, { token: "a" });
    alice.raw.close();
    await new Promise((r) => setTimeout(r, 50));
    const bob = new Raw(url);
    await bob.open();
    const w = await bob.hello({ token: "b", sessionId: alice.sessionId, lastSeq: alice.lastSeq, resumeToken: alice.resumeToken, capabilities: {} });
    assert.strictEqual(w.type === "welcome" && w.resumed, false);
    assert.notStrictEqual(w.type === "welcome" && w.sessionId, alice.sessionId);
    bob.close();
  });
});

test("two clients both receive diffs; unsubscribe stops them", async () => {
  const { server } = taskServer();
  await withServer(server, async (url) => {
    const a = new Raw(url);
    const b = new Raw(url);
    await Promise.all([a.open(), b.open()]);
    await Promise.all([a.hello(), b.hello()]);
    a.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    b.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    await Promise.all([
      a.waitFor((f) => f.type === "snapshot"),
      b.waitFor((f) => f.type === "snapshot"),
    ]);
    a.send({ type: "action", id: "a1", name: "createTask", args: { title: "shared" }, idempotencyKey: "k1" });
    await b.waitFor((f) => f.type === "diff", "b diff");
    await a.waitFor((f) => f.type === "ack");

    b.send({ type: "unsubscribe", id: "s1" });
    await new Promise((r) => setTimeout(r, 30));
    const bDiffsBefore = b.frames.filter((f) => f.type === "diff").length;
    a.send({ type: "action", id: "a2", name: "createTask", args: { title: "second" }, idempotencyKey: "k2" });
    await a.waitFor((f) => f.type === "ack" && f.id === "a2");
    await new Promise((r) => setTimeout(r, 50));
    assert.strictEqual(b.frames.filter((f) => f.type === "diff").length, bDiffsBefore);
    a.close();
    b.close();
  });
});

test("backpressure: slow socket diffs coalesce to latest state", async () => {
  // Threshold -1 forces the coalescing path deterministically:
  // bufferedAmount is always > -1, so diffs wait coalesceMaxMs and
  // collapse into one.
  const { server, state } = taskServer({ backpressureBytes: -1, coalesceMaxMs: 80 });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    raw.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    await raw.waitFor((f) => f.type === "snapshot");
    for (let i = 0; i < 10; i++) {
      state.tasks.push({ id: i, title: `t${i}`, done: false });
      await server.publish();
    }
    const diffFrame = await raw.waitFor((f) => f.type === "diff", "coalesced diff");
    await new Promise((r) => setTimeout(r, 150));
    const diffs = raw.frames.filter((f) => f.type === "diff");
    assert.strictEqual(diffs.length, 1, "10 publishes coalesced into 1 diff");
    assert.deepStrictEqual(
      diffFrame.type === "diff" && applyPatch([], diffFrame.patch),
      state.tasks,
    );
    raw.close();
  });
});

test("attach to existing http server at custom path; listen serves 404 over http", async () => {
  const { server } = taskServer();
  const http = createServer((_req, res) => {
    res.end("app");
  });
  server.attach(http, "/live");
  await new Promise<void>((r) => http.listen(0, r));
  const address = http.address();
  const port = typeof address === "object" && address ? address.port : 0;
  try {
    const raw = new Raw(`ws://127.0.0.1:${port}/live`);
    await raw.open();
    const welcome = await raw.hello();
    assert.strictEqual(welcome.type, "welcome");
    raw.close();
  } finally {
    await server.close();
    await new Promise<void>((r) => http.close(() => r()));
  }

  const { server: server2 } = taskServer();
  const { port: port2 } = await server2.listen(0);
  try {
    const status = await new Promise<number>((resolve, reject) => {
      get(`http://127.0.0.1:${port2}/`, (res) => resolve(res.statusCode ?? 0)).on("error", reject);
    });
    assert.strictEqual(status, 404);
  } finally {
    await server2.close();
  }
});

test("express and fastify adapters attach upgrade handling", async () => {
  // Express shape: middleware(req, res, next) with req.socket.server.
  const { server } = taskServer();
  const http = createServer((_req, res) => res.end("ok"));
  await new Promise<void>((r) => http.listen(0, r));
  const port = (http.address() as { port: number }).port;
  try {
    const middleware = expressAdapter(server);
    let nextCalled = false;
    middleware(
      { socket: { server: http } } as never,
      {} as never,
      () => { nextCalled = true; },
    );
    assert.ok(nextCalled);
    const raw = new Raw(`ws://127.0.0.1:${port}/restless`);
    await raw.open();
    assert.strictEqual((await raw.hello()).type, "welcome");
    raw.close();
  } finally {
    await server.close();
    await new Promise<void>((r) => http.close(() => r()));
  }

  // Fastify shape: plugin(instance, opts, done) with instance.server.
  const { server: server2 } = taskServer();
  const http2 = createServer((_req, res) => res.end("ok"));
  await new Promise<void>((r) => http2.listen(0, r));
  const port2 = (http2.address() as { port: number }).port;
  try {
    const plugin = fastifyAdapter(server2, "/ws");
    await new Promise<void>((resolve) => {
      void plugin({ server: http2 }, {}, () => resolve());
    });
    const raw = new Raw(`ws://127.0.0.1:${port2}/ws`);
    await raw.open();
    assert.strictEqual((await raw.hello()).type, "welcome");
    raw.close();
  } finally {
    await server2.close();
    await new Promise<void>((r) => http2.close(() => r()));
  }
});

test("programmatic query/runAction enforce authorize and publish", async () => {
  const { server, state } = taskServer();
  server.action("adminOnly", () => "done", {
    authorize: (ctx) => (ctx.user as { role?: string } | null)?.role === "admin",
  });
  assert.deepStrictEqual(await server.query("tasks"), []);
  const created = await server.runAction("createTask", { title: "via bridge" }, { user: { id: "u1" }, sessionId: "bridge" }, "key-1");
  assert.deepStrictEqual(created, { id: 1, title: "via bridge", done: false });
  const dupe = await server.runAction("createTask", { title: "again" }, { user: { id: "u1" }, sessionId: "bridge" }, "key-1");
  assert.deepStrictEqual(dupe, created);
  assert.strictEqual(state.creates, 1);
  await assert.rejects(
    server.runAction("adminOnly", {}, { user: { role: "viewer" }, sessionId: "x" }),
    (e: unknown) => (e as { code?: string }).code === "forbidden",
  );
  await assert.rejects(server.query("nope"), (e: unknown) => (e as { code?: string }).code === "not_found");
  assert.ok(server.hasLive("tasks") && server.hasAction("createTask"));
  await server.close();
});

/* ---------------- fix 4: edge auto-publish + bootSeq ---------------- */

function edgeHook() {
  const published: { query: string; args: unknown; data: unknown; seq: number }[] = [];
  return {
    published,
    snapshotUrlTemplate: "https://cdn.example/edge/latest/{query}?args={args}",
    publish(query: string, args: unknown, data: unknown, opts: { seq: number }) {
      published.push({ query, args, data: JSON.parse(JSON.stringify(data)), seq: opts.seq });
      return { hash: `hash-${opts.seq}`, url: `/edge/hash-${opts.seq}` };
    },
  };
}

test("fix4: public query auto-publishes on seed, action and publish(); seq only on change", async () => {
  const hook = edgeHook();
  const state = { n: 1 };
  const server = createRestlessServer({ edge: hook });
  server.live("board", () => ({ n: state.n }), { public: true, publicArgs: [{}] });
  server.live("private", () => ({ secret: true }));
  server.action("bump", () => { state.n++; return state.n; });
  try {
    // Seeded by publicArgs (async registration refresh).
    const seeded = await server.publishEdge("board", {});
    assert.strictEqual(seeded?.seq, 1);
    assert.deepStrictEqual(seeded?.data, { n: 1 });
    assert.strictEqual(hook.published.length, 1);

    // No change -> no republish, same seq.
    await server.publish();
    assert.strictEqual(hook.published.length, 1);
    assert.strictEqual(server.edgeSnapshot("board", {})?.seq, 1);

    // Action change -> auto-publish before runAction resolves.
    await server.runAction("bump", {});
    assert.strictEqual(hook.published.length, 2);
    assert.deepStrictEqual(hook.published[1], { query: "board", args: {}, data: { n: 2 }, seq: 2 });

    // External change + publish() with zero subscribers -> updated.
    state.n = 5;
    await server.publish("board");
    assert.strictEqual(hook.published.length, 3);
    assert.strictEqual(server.edgeSnapshot("board", {})?.seq, 3);
    assert.deepStrictEqual(server.edgeSnapshot("board", {})?.data, { n: 5 });

    // Non-public queries never reach the edge.
    assert.strictEqual(await server.publishEdge("private", {}), undefined);
    assert.ok(hook.published.every((p) => p.query === "board"));
  } finally {
    await server.close();
  }
});

test("fix4: welcome advertises edgeSnapshotUrl only when edge configured; bootSeq gets diff catchup", async () => {
  const hook = edgeHook();
  const state = { items: ["a"] as string[] };
  const server = createRestlessServer({ edge: hook });
  server.live("board", () => ({ items: [...state.items] }), { public: true });
  server.action("add", (args: { item: string }) => { state.items.push(args.item); return state.items.length; });
  await withServer(server, async (url) => {
    const boot = await server.publishEdge("board", {});
    assert.strictEqual(boot?.seq, 1);
    await server.runAction("add", { item: "b" });
    await server.runAction("add", { item: "c" });
    assert.strictEqual(server.edgeSnapshot("board", {})?.seq, 3);

    // Client that booted from seq 1: welcome advertises the template,
    // subscribe answers a diff (not snapshot) landing exactly current.
    const raw = new Raw(url);
    await raw.open();
    const welcome = await raw.hello();
    assert.strictEqual(welcome.type, "welcome");
    assert.strictEqual(
      welcome.type === "welcome" ? welcome.edgeSnapshotUrl : undefined,
      "https://cdn.example/edge/latest/{query}?args={args}",
    );
    raw.send({ type: "subscribe", id: "s1", query: "board", args: {}, bootSeq: 1 });
    const reply = await raw.waitFor((f) => f.type === "diff" || f.type === "snapshot", "boot reply");
    assert.strictEqual(reply.type, "diff", "bootSeq catchup must be a diff, not a snapshot");
    const caughtUp = applyPatch({ items: ["a"] }, reply.type === "diff" ? reply.patch : []);
    assert.deepStrictEqual(caughtUp, { items: ["a", "b", "c"] });

    // Already-current bootSeq: empty diff, still exact.
    raw.send({ type: "subscribe", id: "s2", query: "board", args: {}, bootSeq: 3 });
    const current = await raw.waitFor(
      (f) => (f.type === "diff" || f.type === "snapshot") && "id" in f && f.id === "s2",
      "current boot reply",
    );
    assert.strictEqual(current.type, "diff");
    assert.deepStrictEqual(current.type === "diff" ? current.patch : null, []);

    // Unknown/evicted bootSeq: honest fallback to a full snapshot.
    raw.send({ type: "subscribe", id: "s3", query: "board", args: {}, bootSeq: 999 });
    const fallback = await raw.waitFor(
      (f) => (f.type === "diff" || f.type === "snapshot") && "id" in f && f.id === "s3",
      "fallback reply",
    );
    assert.strictEqual(fallback.type, "snapshot");
    assert.deepStrictEqual(fallback.type === "snapshot" ? fallback.data : null, { items: ["a", "b", "c"] });
    raw.close();
  });

  // No edge configured: welcome shape unchanged (no extra field).
  const plain = createRestlessServer();
  plain.live("board", () => ({}), { public: true });
  await withServer(plain, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    const welcome = await raw.hello();
    assert.deepStrictEqual(Object.keys(welcome).sort(), ["resumed", "seq", "sessionId", "type"]);
    raw.close();
  });
});

test("fix9: bootSeq catchup diff goes through the batch queue (delivery order = seq order)", async () => {
  const hook = edgeHook();
  const state = { items: ["a"] as string[] };
  const server = createRestlessServer({ edge: hook, batchWindowMs: 30 });
  server.live("board", () => ({ items: [...state.items] }), { public: true });
  server.action("add", (args: { item: string }) => { state.items.push(args.item); return state.items.length; });
  await withServer(server, async (url) => {
    const boot = await server.publishEdge("board", {});
    assert.strictEqual(boot?.seq, 1);
    await server.runAction("add", { item: "b" });
    await server.runAction("add", { item: "c" });
    assert.strictEqual(server.edgeSnapshot("board", {})?.seq, 3);

    const raw = new Raw(url);
    await raw.open();
    await raw.hello({ capabilities: { piggyback: true, batch: true, compression: "zlib", bulkSnapshot: true } });
    // Plain snapshot for s0 and bootSeq catchup for s1, back to back:
    // both must land in one batch, snapshot first, catchup second.
    raw.send({ type: "subscribe", id: "s0", query: "board", args: {} });
    raw.send({ type: "subscribe", id: "s1", query: "board", args: {}, bootSeq: 1 });
    const batch = await raw.waitFor((f) => f.type === "batch", "batch");
    assert.strictEqual(batch.type, "batch");
    if (batch.type !== "batch") return;
    assert.strictEqual(batch.frames.length, 2);
    assert.strictEqual(batch.frames[0].type, "snapshot");
    assert.strictEqual(batch.frames[0].id, "s0");
    assert.strictEqual(batch.frames[1].type, "diff");
    assert.strictEqual(batch.frames[1].id, "s1");
    assert.ok(batch.frames[0].seq < batch.frames[1].seq, "delivery order equals seq order");
    const caughtUp = applyPatch(
      { items: ["a"] },
      batch.frames[1].type === "diff" ? batch.frames[1].patch : [],
    );
    assert.deepStrictEqual(caughtUp, { items: ["a", "b", "c"] });
    raw.close();
  });
});

test("fix10: Infinity thresholds are omitted from welcome.capabilities, not null", async () => {
  const server = createRestlessServer({ compressionThresholdBytes: Infinity, bulkSnapshotRatio: Infinity });
  server.live("tasks", () => []);
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    const welcome = await raw.hello({
      capabilities: { piggyback: true, batch: true, compression: "zlib", bulkSnapshot: true },
    });
    assert.strictEqual(welcome.type, "welcome");
    if (welcome.type !== "welcome") return;
    const caps = welcome.capabilities as unknown as Record<string, unknown>;
    assert.strictEqual(caps.compression, null);
    assert.strictEqual(caps.bulkSnapshot, false);
    assert.ok(!("compressionThresholdBytes" in caps), "Infinity threshold must be omitted, not null");
    assert.ok(!("bulkSnapshotRatio" in caps), "Infinity ratio must be omitted, not null");
    // The raw bytes must not carry a null where the type promises a number.
    assert.ok(!JSON.stringify(raw.frames[0]).includes("compressionThresholdBytes"));
    raw.close();
  });
  // Finite values are still echoed.
  const finite = createRestlessServer({ compressionThresholdBytes: 2048, bulkSnapshotRatio: 0.5 });
  finite.live("tasks", () => []);
  await withServer(finite, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    const welcome = await raw.hello({
      capabilities: { piggyback: true, batch: true, compression: "zlib", bulkSnapshot: true },
    });
    assert.strictEqual(welcome.type, "welcome");
    if (welcome.type !== "welcome") return;
    assert.strictEqual(welcome.capabilities?.compressionThresholdBytes, 2048);
    assert.strictEqual(welcome.capabilities?.bulkSnapshotRatio, 0.5);
    raw.close();
  });
});

test("fix4: authorize rejecting anonymous ctx publishes nothing to edge", async () => {
  const hook = edgeHook();
  const server = createRestlessServer({ edge: hook });
  server.live("board", () => ({ n: 1 }), {
    public: true,
    authorize: (ctx) => ctx.user !== null,
  });
  try {
    assert.strictEqual(await server.publishEdge("board", {}), undefined);
    assert.strictEqual(hook.published.length, 0);
    assert.strictEqual(server.edgeSnapshot("board", {}), undefined);
  } finally {
    await server.close();
  }
});

test("fix4: edge hook failure does not break actions; publishEdge surfaces it", async () => {
  const state = { n: 0 };
  const server = createRestlessServer({
    edge: {
      snapshotUrlTemplate: "https://cdn.example/edge/latest/{query}?args={args}",
      publish() { throw new Error("cdn down"); },
    },
  });
  server.live("board", () => ({ n: state.n }), { public: true, publicArgs: [{}] });
  server.action("bump", () => ++state.n);
  try {
    await assert.rejects(server.publishEdge("board", {}), /cdn down/);
    const result = await server.runAction("bump", {});
    assert.strictEqual(result, 1, "action still succeeds");
    assert.ok(server.lastEdgeError instanceof Error);
  } finally {
    await server.close();
  }
});
test("debug endpoint off by default; on: index/query/action/frames, token gate, warning", async () => {
  // Off: plain 404, no frame recording.
  {
    const { server } = taskServer();
    await withServer(server, async (_url, port) => {
      const res = await fetch(`http://127.0.0.1:${port}/__restless/debug`);
      assert.strictEqual(res.status, 404);
      assert.deepStrictEqual(server.frameLog(), []);
    });
  }

  const warnings: string[] = [];
  const origWarn = console.warn;
  console.warn = (...a: unknown[]) => { warnings.push(a.join(" ")); };
  let server: RestlessServer;
  try {
    ({ server } = taskServer({
      auth: (token) => (token === "sekret" ? { id: "u1" } : null),
      debug: { token: "dbg-token", user: { id: "debug-user" } },
    }));
  } finally {
    console.warn = origWarn;
  }
  assert.ok(warnings.some((w) => /DEBUG ENDPOINT ENABLED/.test(w) && /NEVER enable/.test(w)),
    "loud warning on enable");
  server.live("meta", () => ({ ok: true }), {
    description: "Server meta",
    outputSchema: { type: "object" },
  });
  assert.deepStrictEqual(server.registry().live.find((e) => e.name === "meta"), {
    name: "meta", description: "Server meta", outputSchema: { type: "object" },
  });

  await withServer(server, async (url, port) => {
    const base = `http://127.0.0.1:${port}/__restless/debug`;
    const auth = { "x-restless-debug-token": "dbg-token" };

    assert.strictEqual((await fetch(base)).status, 401, "token required");
    assert.strictEqual((await fetch(base, { headers: { "x-restless-debug-token": "nope" } })).status, 401);

    const index = await (await fetch(base, { headers: auth })).json();
    assert.strictEqual(index.debug, true);
    assert.deepStrictEqual(index.live.map((e: any) => e.name), ["tasks", "meta"]);
    assert.deepStrictEqual(index.actions.map((e: any) => e.name), ["createTask"]);

    // Action over HTTP, then query sees it.
    let res = await fetch(`${base}/actions/createTask`, {
      method: "POST", headers: { ...auth, "content-type": "application/json" },
      body: JSON.stringify({ args: { title: "via debug" } }),
    });
    assert.strictEqual(res.status, 200);
    assert.strictEqual((await res.json()).data.title, "via debug");

    res = await fetch(`${base}/queries/tasks`, { headers: auth });
    assert.strictEqual((await res.json()).data.length, 1);

    // Errors use the consistent shape.
    res = await fetch(`${base}/queries/nope`, { headers: auth });
    assert.strictEqual(res.status, 404);
    const err = await res.json();
    assert.deepStrictEqual(
      { code: err.error.code, status: err.error.status },
      { code: "not_found", status: 404 });
    res = await fetch(`${base}/queries/tasks`, { method: "POST", headers: auth });
    assert.strictEqual(res.status, 405);
    assert.strictEqual((await res.json()).error.code, "method_not_allowed");

    // Frame log: WS session recorded both ways, hello token redacted,
    // JSONL export parseable line by line.
    const raw = new Raw(url);
    await raw.open();
    await raw.hello({ token: "sekret" });
    raw.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    await raw.waitFor((f) => f.type === "snapshot");
    raw.close();

    const log = server.frameLog();
    assert.ok(log.some((e) => e.dir === "in" && e.frame.type === "hello"));
    assert.ok(log.some((e) => e.dir === "out" && e.frame.type === "snapshot"));
    assert.ok(!JSON.stringify(log).includes("sekret"), "token never recorded");

    res = await fetch(`${base}/frames`, { headers: auth });
    assert.strictEqual(res.status, 200);
    assert.match(res.headers.get("content-type")!, /ndjson/);
    const lines = (await res.text()).trim().split("\n").map((l) => JSON.parse(l));
    assert.ok(lines.length >= 4);
    assert.ok(lines.every((l: any) => l.frame && (l.dir === "in" || l.dir === "out")));
    assert.strictEqual(server.exportFrameLog().trim().split("\n").length, lines.length);
  });
});

test("frameLog option records without debug endpoint, bounded", async () => {
  const { server } = taskServer({ frameLog: 3 });
  await withServer(server, async (url, port) => {
    assert.strictEqual((await fetch(`http://127.0.0.1:${port}/__restless/debug`)).status, 404);
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    raw.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    await raw.waitFor((f) => f.type === "snapshot");
    raw.send({ type: "ping", t: 1 });
    await raw.waitFor((f) => f.type === "pong");
    raw.close();
    assert.strictEqual(server.frameLog().length, 3, "ring capacity enforced");
    server.clearFrameLog();
    assert.deepStrictEqual(server.frameLog(), []);
    assert.strictEqual(server.exportFrameLog(), "");
  });
});

/* ---------------- FIX.md items 15 + 16 ---------------- */

/** Inflate `compressed` frames so tests can assert on inner frames. */
function inflated(raw: Raw): ServerFrame[] {
  return raw.frames.map((f) => {
    if (f.type === "compressed") {
      return JSON.parse(inflateSync(Buffer.from(f.data, "base64")).toString()) as ServerFrame;
    }
    return f;
  });
}

/** Poll until the clients have collectively received n frames of a type. */
async function waitForFrameCount(
  clients: Raw[],
  type: string,
  n: number,
  timeoutMs = 10000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const count = clients.reduce(
      (sum, c) => sum + inflated(c).filter((f) => f.type === type).length,
      0,
    );
    if (count >= n) return;
    if (Date.now() > deadline) {
      throw new Error(`timed out waiting for ${n} ${type} frames; got ${count}`);
    }
    await new Promise((r) => setTimeout(r, 10));
  }
}

test("item15: async compression keeps seq order across a burst of large frames", async () => {
  const big = (n: number) => ({
    rows: Array.from({ length: 300 }, (_, i) => ({ id: i, text: `rev-${n}-` + "x".repeat(60) })),
  });
  const state = { doc: big(0) };
  const server = createRestlessServer({ compressionThresholdBytes: 256 });
  server.live("doc", () => state.doc);
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    raw.send({ type: "hello", protocol: 1, capabilities: { compression: "zlib" } });
    await raw.waitFor((f) => f.type === "welcome");
    raw.send({ type: "subscribe", id: "s1", query: "doc", args: {} });
    await raw.waitFor((f) => f.type === "snapshot" || f.type === "compressed", "snapshot");
    // Fire 5 large publishes without waiting for delivery: with sync
    // compression this would block the loop for the whole burst; with
    // async compression the frames queue on the per-session chain.
    for (let n = 1; n <= 5; n++) {
      state.doc = big(n);
      await server.publish();
    }
    await waitForFrameCount([raw], "diff", 5);
    const frames = inflated(raw);
    const compressed = raw.frames.filter((f) => f.type === "compressed");
    assert.ok(compressed.length >= 6, `expected snapshot + 5 diffs compressed, got ${compressed.length}`);
    const seqs = frames
      .filter((f) => typeof (f as { seq?: number }).seq === "number")
      .map((f) => (f as { seq: number }).seq);
    for (let i = 1; i < seqs.length; i++) {
      assert.ok(seqs[i] > seqs[i - 1], `seqs strictly increasing: ${seqs.join(",")}`);
    }
    let data: unknown = null;
    for (const f of frames) {
      if (f.type === "snapshot") data = f.data;
      else if (f.type === "diff") data = applyPatch(data, f.patch);
    }
    assert.deepStrictEqual(data, big(5), "replica converges on the latest state");
    raw.close();
  });
});

test("item15: resume replay reuses cached compressed bytes", async () => {
  const big = { rows: Array.from({ length: 200 }, (_, i) => ({ id: i, text: "repetitive text ".repeat(4) })) };
  const server = createRestlessServer({ compressionThresholdBytes: 256 });
  server.live("big", () => big);
  await withServer(server, async (url) => {
    const first = new Raw(url);
    await first.open();
    first.send({ type: "hello", protocol: 1, capabilities: { compression: "zlib" } });
    const welcome = await first.waitFor((f) => f.type === "welcome");
    const sessionId = welcome.type === "welcome" ? welcome.sessionId : "";
    const resumeToken = welcome.type === "welcome" ? welcome.resumeToken : "";
    first.send({ type: "subscribe", id: "s1", query: "big", args: {} });
    await first.waitFor((f) => f.type === "compressed", "compressed snapshot");
    // (The extended welcome is itself large enough to compress at
    // this threshold, so assert deltas, not absolute counts.)
    const before = server.compressionStats();
    first.close();
    await new Promise((r) => setTimeout(r, 50));

    // Resume claiming nothing received: the buffered snapshot replays
    // byte-identically, so it must come from the cache, not a recompress.
    const second = new Raw(url);
    await second.open();
    second.send({ type: "hello", protocol: 1, sessionId, lastSeq: 0, resumeToken, capabilities: { compression: "zlib" } });
    const welcome2 = await second.waitFor((f) => f.type === "welcome");
    assert.strictEqual(welcome2.type === "welcome" && welcome2.resumed, true);
    // The replayed snapshot must arrive (the resumed welcome goes
    // out plain: its compressed wrapper is bigger than the 311-byte
    // welcome itself, so the "only when smaller" rule keeps it raw).
    await waitForFrameCount([second], "snapshot", 1);
    const after = server.compressionStats();
    assert.strictEqual(after.wsCacheHits, before.wsCacheHits + 1, "replay reused cached bytes");
    assert.ok(
      after.wsCompressions <= before.wsCompressions + 1,
      "replayed snapshot did not recompress (only the new welcome may)",
    );
    second.close();
  });
});

test("item15: maxPendingCompressions: 0 sends large frames uncompressed, still in order", async () => {
  const big = { rows: Array.from({ length: 200 }, (_, i) => ({ id: i, text: "repetitive text ".repeat(4) })) };
  const server = createRestlessServer({ compressionThresholdBytes: 256, maxPendingCompressions: 0 });
  server.live("big", () => big);
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    raw.send({ type: "hello", protocol: 1, capabilities: { compression: "zlib" } });
    await raw.waitFor((f) => f.type === "welcome");
    raw.send({ type: "subscribe", id: "s1", query: "big", args: {} });
    const snapshot = await raw.waitFor((f) => f.type === "snapshot", "uncompressed snapshot");
    assert.deepStrictEqual(snapshot.type === "snapshot" && snapshot.data, big);
    assert.strictEqual(raw.frames.filter((f) => f.type === "compressed").length, 0);
    assert.ok(server.compressionStats().wsUncompressedDueToBacklog >= 1);
    raw.close();
  });
});

test("item16: shared query runs the handler once for 100 subscribers", async () => {
  let calls = 0;
  let rev = 0;
  const server = createRestlessServer();
  server.live("board", () => { calls++; return { rev }; }, { shared: true });
  await withServer(server, async (url) => {
    const clients: Raw[] = [];
    for (let i = 0; i < 10; i++) {
      const c = new Raw(url);
      await c.open();
      await c.hello();
      clients.push(c);
    }
    for (const c of clients) {
      for (let k = 0; k < 10; k++) c.send({ type: "subscribe", id: `s${k}`, query: "board", args: {} });
    }
    await waitForFrameCount(clients, "snapshot", 100);
    assert.strictEqual(calls, 100, "subscribe still evaluates per subscription");
    calls = 0;
    rev = 1;
    await server.publish();
    await waitForFrameCount(clients, "diff", 100);
    assert.strictEqual(calls, 1, "one handler run for 100 subscribers");
    for (const c of clients) {
      let data: unknown = { rev: 0 };
      for (const f of c.frames) {
        if (f.type === "snapshot") data = f.data;
        else if (f.type === "diff") data = applyPatch(data, f.patch);
      }
      assert.deepStrictEqual(data, { rev: 1 }, "every subscriber converges");
    }
    clients.forEach((c) => c.close());
  });
});

test("item16: per-user queries are never shared; shared handlers see a neutral ctx", async () => {
  let mineCalls = 0;
  let rev = 0;
  const server = createRestlessServer({
    auth: (token) => (token === "alice" ? { id: "alice" } : token === "bob" ? { id: "bob" } : null),
  });
  server.live("mine", (_args, ctx) => {
    mineCalls++;
    return { user: (ctx.user as { id: string }).id, rev };
  });
  server.live("who", (_args, ctx) => ({ user: ctx.user === null ? "neutral" : "leaked" }), { shared: true });
  await withServer(server, async (url) => {
    const alice = new Raw(url);
    await alice.open();
    await alice.hello({ token: "alice" });
    const bob = new Raw(url);
    await bob.open();
    await bob.hello({ token: "bob" });
    alice.send({ type: "subscribe", id: "m", query: "mine", args: {} });
    bob.send({ type: "subscribe", id: "m", query: "mine", args: {} });
    alice.send({ type: "subscribe", id: "w", query: "who", args: {} });
    const aliceSnap = await alice.waitFor((f) => f.type === "snapshot" && f.id === "m");
    const bobSnap = await bob.waitFor((f) => f.type === "snapshot" && f.id === "m");
    assert.deepStrictEqual(aliceSnap.type === "snapshot" && aliceSnap.data, { user: "alice", rev: 0 });
    assert.deepStrictEqual(bobSnap.type === "snapshot" && bobSnap.data, { user: "bob", rev: 0 });
    const whoSnap = await alice.waitFor((f) => f.type === "snapshot" && f.id === "w");
    // Subscribe snapshots still evaluate per subscription with the
    // subscriber's own ctx (authorize needs it, and the snapshot
    // goes only to that subscriber). Sharing applies to publish
    // passes — so the publish below must compute with a neutral ctx.
    assert.deepStrictEqual(
      whoSnap.type === "snapshot" && whoSnap.data,
      { user: "leaked" },
      "subscribe snapshot uses the subscriber's ctx (unchanged)",
    );
    await server.publish("who");
    const whoDiff = await alice.waitFor((f) => f.type === "diff" && f.id === "w", "who diff");
    let whoData: unknown = whoSnap.type === "snapshot" ? whoSnap.data : null;
    if (whoDiff.type === "diff") whoData = applyPatch(whoData, whoDiff.patch);
    assert.deepStrictEqual(
      whoData,
      { user: "neutral" },
      "shared publish pass never runs the handler with a subscriber's user",
    );
    mineCalls = 0;
    rev = 1;
    await server.publish("mine");
    await alice.waitFor((f) => f.type === "diff" && f.id === "m", "alice diff");
    await bob.waitFor((f) => f.type === "diff" && f.id === "m", "bob diff");
    assert.strictEqual(mineCalls, 2, "unshared query recomputes per subscriber");
    alice.close();
    bob.close();
  });
});

test("item16: shared queries run once per args variant, not once per query", async () => {
  let calls = 0;
  let rev = 0;
  const seenArgs: unknown[] = [];
  const server = createRestlessServer();
  server.live("board", (args) => { calls++; seenArgs.push(args); return { rev }; }, { shared: true });
  await withServer(server, async (url) => {
    const a = new Raw(url);
    await a.open();
    await a.hello();
    const b = new Raw(url);
    await b.open();
    await b.hello();
    a.send({ type: "subscribe", id: "s1", query: "board", args: { room: 1 } });
    a.send({ type: "subscribe", id: "s2", query: "board", args: { room: 2 } });
    b.send({ type: "subscribe", id: "s1", query: "board", args: { room: 1 } });
    await a.waitFor((f) => f.type === "snapshot" && f.id === "s2");
    await b.waitFor((f) => f.type === "snapshot");
    calls = 0;
    seenArgs.length = 0;
    rev = 1;
    await server.publish("board");
    await waitForFrameCount([a, b], "diff", 3);
    assert.strictEqual(calls, 2, "one run per args variant");
    assert.deepStrictEqual(seenArgs, [{ room: 1 }, { room: 2 }]);
    calls = 0;
    seenArgs.length = 0;
    rev = 2;
    await server.publish("board", { room: 2 });
    await waitForFrameCount([a, b], "diff", 4);
    assert.strictEqual(calls, 1, "targeted publish runs only the matching variant");
    assert.deepStrictEqual(seenArgs, [{ room: 2 }]);
    a.close();
    b.close();
  });
});
