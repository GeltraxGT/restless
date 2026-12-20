import { test } from "node:test";
import assert from "node:assert";
import { WebSocket } from "ws";
import { RestlessError, type ErrorFrame, type ServerFrame } from "@geltraxgt/restless-protocol";
import {
  createRestlessServer,
  type RestlessServer,
} from "../src/index.js";

/* Raw frame-level client (mirrors the helper in server.test.ts),
 * plus close-code tracking for the socket-limit tests. */
class Raw {
  frames: ServerFrame[] = [];
  closeCode: number | null = null;
  private waiters: { pred: (f: ServerFrame) => boolean; resolve: (f: ServerFrame) => void }[] = [];
  private closeWaiters: ((code: number) => void)[] = [];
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
    this.ws.on("close", (code) => {
      this.closeCode = code;
      for (const w of this.closeWaiters.splice(0)) w(code);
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

  sendRawText(text: string): void {
    this.ws.send(text);
  }

  waitFor(pred: (f: ServerFrame) => boolean, what = "frame"): Promise<ServerFrame> {
    const existing = this.frames.find(pred);
    if (existing) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`timed out waiting for ${what}; got ${JSON.stringify(this.frames)}`)), 5000);
      this.waiters.push({
        pred,
        resolve: (f) => {
          clearTimeout(timer);
          resolve(f);
        },
      });
    });
  }

  async waitForClose(what = "close"): Promise<number> {
    if (this.closeCode !== null) return this.closeCode;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`timed out waiting for ${what}`)), 5000);
      this.closeWaiters.push((code) => {
        clearTimeout(timer);
        resolve(code);
      });
    });
  }

  async hello(extra: Record<string, unknown> = {}): Promise<ServerFrame> {
    this.send({ type: "hello", protocol: 1, ...extra });
    return this.waitFor((f) => f.type === "welcome" || f.type === "error", "welcome");
  }

  close(): void {
    this.ws.close();
  }

  terminate(): void {
    this.ws.terminate();
  }
}

async function withServer(
  server: RestlessServer,
  fn: (url: string) => Promise<void>,
): Promise<void> {
  const { port } = await server.listen(0);
  try {
    await fn(`ws://127.0.0.1:${port}/restless`);
  } finally {
    await server.close();
  }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Narrow a frame to welcome (asserting the type for TS). */
function asWelcome(frame: ServerFrame): Extract<ServerFrame, { type: "welcome" }> {
  assert.strictEqual(frame.type, "welcome");
  return frame as Extract<ServerFrame, { type: "welcome" }>;
}

/** Wait until `raw` has received `n` frames matching `pred`. */
async function waitForCount(
  raw: Raw,
  n: number,
  pred: (f: ServerFrame) => boolean,
  what: string,
): Promise<ServerFrame[]> {
  const start = Date.now();
  for (;;) {
    const found = raw.frames.filter(pred);
    if (found.length >= n) return found.slice(0, n);
    if (Date.now() - start > 5000) {
      throw new Error(`timed out waiting for ${n} ${what}; got ${JSON.stringify(raw.frames)}`);
    }
    await sleep(10);
  }
}

/* ---------------- FIX.md item 3: socket limits ---------------- */

test("item 3: maxFrameBytes — oversized frame closes the socket with 1009", async () => {
  const server = createRestlessServer({ maxFrameBytes: 1024 });
  server.live("tasks", () => []);
  server.action("createTask", () => ({ id: 1 }));
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    const welcome = await raw.hello();
    assert.strictEqual(welcome.type, "welcome");
    // ~5 KiB frame, well over the 1 KiB cap.
    raw.send({
      type: "action", id: "a1", name: "createTask",
      args: { pad: "x".repeat(5000) }, idempotencyKey: "k1",
    });
    assert.strictEqual(await raw.waitForClose("1009 close"), 1009);
    raw.terminate();
  });
});

test("item 3: maxFrameBytes default — a 20 KiB frame is accepted, a 100 KiB frame is not", async () => {
  const server = createRestlessServer();
  server.live("tasks", () => []);
  server.action("echo", (args: { pad: string }) => args.pad.length);
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    raw.send({
      type: "action", id: "a1", name: "echo",
      args: { pad: "x".repeat(20 * 1024) }, idempotencyKey: "k1",
    });
    const ack = await raw.waitFor((f) => f.type === "ack");
    assert.strictEqual(ack.type === "ack" && ack.result, 20 * 1024);
    raw.send({
      type: "action", id: "a2", name: "echo",
      args: { pad: "x".repeat(100 * 1024) }, idempotencyKey: "k2",
    });
    assert.strictEqual(await raw.waitForClose("1009 close"), 1009);
    raw.terminate();
  });
});

test("item 3: helloTimeoutMs — silent socket closes with 4408", async () => {
  const server = createRestlessServer({ helloTimeoutMs: 150 });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    assert.strictEqual(await raw.waitForClose("4408 close"), 4408);
    raw.terminate();
  });
});

test("item 3: helloTimeoutMs — a prompt hello is not timed out", async () => {
  const server = createRestlessServer({ helloTimeoutMs: 150 });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    const welcome = await raw.hello();
    assert.strictEqual(welcome.type, "welcome");
    await sleep(300);
    assert.strictEqual(raw.closeCode, null, "socket stayed open after hello");
    raw.send({ type: "ping", t: 1 });
    const pong = await raw.waitFor((f) => f.type === "pong");
    assert.deepStrictEqual(pong, { type: "pong", t: 1 });
    raw.close();
  });
});

test("item 3: rateLimit — over the limit sends rate_limited with the action id, socket stays open", async () => {
  const server = createRestlessServer({ rateLimit: { actionsPerSec: 1, burst: 2 } });
  let runs = 0;
  server.action("inc", () => ++runs);
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    // Bucket at welcome: burst (2) + extra post-welcome burst (2)
    // = 4 tokens; refill is 1/s, so 6 fast actions -> 4 acks, 2 errors.
    for (let i = 1; i <= 6; i++) {
      raw.send({ type: "action", id: `a${i}`, name: "inc", args: {}, idempotencyKey: `k${i}` });
    }
    const acks = await waitForCount(raw, 4, (f) => f.type === "ack", "acks");
    assert.strictEqual(acks.length, 4);
    assert.strictEqual(runs, 4);
    const err1 = await raw.waitFor((f) => f.type === "error" && f.id === "a5", "rate_limited a5");
    const err2 = await raw.waitFor((f) => f.type === "error" && f.id === "a6", "rate_limited a6");
    assert.strictEqual(err1.type === "error" && err1.code, "rate_limited");
    assert.strictEqual(err2.type === "error" && err2.code, "rate_limited");
    assert.strictEqual(runs, 4, "rate-limited actions never ran");
    // Socket still open: ping/pong works.
    assert.strictEqual(raw.closeCode, null);
    raw.send({ type: "ping", t: 7 });
    assert.deepStrictEqual(await raw.waitFor((f) => f.type === "pong"), { type: "pong", t: 7 });
    raw.close();
  });
});

test("item 3: rateLimit — tokens refill over time, and the post-welcome burst expires", async () => {
  const server = createRestlessServer({ rateLimit: { actionsPerSec: 10, burst: 2 } });
  let runs = 0;
  server.action("inc", () => ++runs);
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    // 4 tokens at welcome (burst 2 + extra burst 2).
    for (let i = 1; i <= 4; i++) {
      raw.send({ type: "action", id: `a${i}`, name: "inc", args: {}, idempotencyKey: `k${i}` });
    }
    await waitForCount(raw, 4, (f) => f.type === "ack", "acks");
    // 5th action right away: over the limit.
    raw.send({ type: "action", id: "a5", name: "inc", args: {}, idempotencyKey: "k5" });
    const err = await raw.waitFor((f) => f.type === "error" && f.id === "a5", "rate_limited a5");
    assert.strictEqual(err.type === "error" && err.code, "rate_limited");
    // After 1.5 s the extra burst has expired but 10/s refill has
    // restored ~2 tokens (capped at burst 2): the next action runs.
    await sleep(1500);
    raw.send({ type: "action", id: "a6", name: "inc", args: {}, idempotencyKey: "k6" });
    const ack = await raw.waitFor((f) => f.type === "ack" && f.id === "a6", "ack a6");
    assert.strictEqual(ack.type === "ack" && ack.result, 5);
    raw.close();
  });
});

test("item 3: rateLimit disabled with actionsPerSec 0", async () => {
  const server = createRestlessServer({ rateLimit: { actionsPerSec: 0, burst: 1 } });
  let runs = 0;
  server.action("inc", () => ++runs);
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    for (let i = 1; i <= 20; i++) {
      raw.send({ type: "action", id: `a${i}`, name: "inc", args: {}, idempotencyKey: `k${i}` });
    }
    await waitForCount(raw, 20, (f) => f.type === "ack", "acks");
    assert.strictEqual(runs, 20);
    assert.ok(!raw.frames.some((f) => f.type === "error"));
    raw.close();
  });
});

test("item 3: maxSubscriptionsPerSession — plain subscribe over the cap errors, re-subscribe of an existing id does not", async () => {
  const server = createRestlessServer({ maxSubscriptionsPerSession: 2 });
  server.live("a", () => 1);
  server.live("b", () => 2);
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    raw.send({ type: "subscribe", id: "s1", query: "a", args: {} });
    const snap1 = await raw.waitFor((f) => f.type === "snapshot" && f.id === "s1", "snapshot s1");
    assert.deepStrictEqual(snap1.type === "snapshot" && snap1.data, 1);
    raw.send({ type: "subscribe", id: "s2", query: "b", args: {} });
    await raw.waitFor((f) => f.type === "snapshot" && f.id === "s2", "snapshot s2");
    raw.send({ type: "subscribe", id: "s3", query: "a", args: {} });
    const err = await raw.waitFor((f) => f.type === "error" && f.id === "s3", "too many subs");
    assert.strictEqual(err.type === "error" && err.code, "bad_request");
    assert.strictEqual(err.type === "error" && err.message, "too many subscriptions");
    // Re-subscribing an existing id (same sub, fresh snapshot) is fine.
    raw.send({ type: "subscribe", id: "s1", query: "a", args: {} });
    await raw.waitFor((f) => f.type === "snapshot" && f.id === "s1", "re-subscribe s1");
    raw.close();
  });
});

test("item 3: maxSubscriptionsPerSession — piggybacked subs over the cap land in welcome.subscriptionErrors", async () => {
  const server = createRestlessServer({ maxSubscriptionsPerSession: 2 });
  server.live("a", () => 1);
  server.live("b", () => 2);
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    const welcome = await raw.hello({
      capabilities: { piggyback: true },
      subscriptions: [
        { id: "s1", query: "a", args: {} },
        { id: "s2", query: "b", args: {} },
        { id: "s3", query: "a", args: {} },
      ],
    });
    assert.strictEqual(welcome.type, "welcome");
    assert.ok(welcome.type === "welcome");
    assert.strictEqual(welcome.snapshots?.length, 2);
    const errors = welcome.subscriptionErrors ?? [];
    assert.strictEqual(errors.length, 1);
    assert.strictEqual(errors[0].id, "s3");
    assert.strictEqual(errors[0].code, "bad_request");
    raw.close();
  });
});

test("item 3: maxSessions — oldest disconnected session is evicted and can no longer resume", async () => {
  const server = createRestlessServer({ maxSessions: 2 });
  await withServer(server, async (url) => {
    const c1 = new Raw(url);
    await c1.open();
    // Extended hello (capabilities) so the welcome carries a
    // resumeToken — PR #44 requires it to resume at all.
    const w1 = asWelcome(await c1.hello({ capabilities: {} }));
    const s1 = w1.sessionId;
    const t1 = w1.resumeToken as string;
    assert.ok(t1);
    c1.close();
    await sleep(50);

    const c2 = new Raw(url);
    await c2.open();
    await c2.hello();
    c2.close();
    await sleep(50);

    // Third session exceeds the cap of 2: oldest disconnected (s1) is evicted.
    const c3 = new Raw(url);
    await c3.open();
    await c3.hello();
    c3.close();
    await sleep(50);

    const retry = new Raw(url);
    await retry.open();
    const wRetry = asWelcome(
      await retry.hello({ sessionId: s1, resumeToken: t1, lastSeq: 0 }),
    );
    assert.strictEqual(wRetry.resumed, false);
    assert.notStrictEqual(wRetry.sessionId, s1);
    retry.close();
  });
});

test("item 3: maxSessionsPerUser — eviction is per user, other users unaffected", async () => {
  const server = createRestlessServer({
    auth: (token) => (token === "good" ? { id: "u1" } : token === "admin" ? { id: "root" } : null),
    maxSessionsPerUser: 1,
  });
  server.live("whoami", (_args, ctx) => ({ user: (ctx.user as { id: string }).id }));
  await withServer(server, async (url) => {
    const c1 = new Raw(url);
    await c1.open();
    // Extended hello (capabilities) so the welcome carries a
    // resumeToken — PR #44 requires it to resume at all.
    const w1 = asWelcome(await c1.hello({ token: "good", capabilities: {} }));
    const s1 = w1.sessionId;
    const t1 = w1.resumeToken as string;
    assert.ok(t1);
    c1.close();
    await sleep(50);

    // Second session for u1 evicts the disconnected first one.
    const c2 = new Raw(url);
    await c2.open();
    const w2 = asWelcome(await c2.hello({ token: "good", capabilities: {} }));
    const s2 = w2.sessionId;
    const t2 = w2.resumeToken as string;
    assert.ok(t2);
    assert.notStrictEqual(s2, s1);
    c2.close();
    await sleep(50);

    // A different user does not evict u1's session.
    const c3 = new Raw(url);
    await c3.open();
    await c3.hello({ token: "admin" });
    c3.close();
    await sleep(50);

    // s2 still resumes (check first: a failed resume of s1 below
    // creates a fresh u1 session, which under the cap of 1 evicts
    // the then-disconnected s2 — correct behaviour, wrong order).
    const retry2 = new Raw(url);
    await retry2.open();
    const wRetry2 = asWelcome(
      await retry2.hello({ token: "good", sessionId: s2, resumeToken: t2, lastSeq: 0 }),
    );
    assert.strictEqual(wRetry2.resumed, true);
    retry2.close();
    await sleep(20);

    // s1 is gone (evicted by s2's creation).
    const retry1 = new Raw(url);
    await retry1.open();
    const wRetry1 = asWelcome(
      await retry1.hello({ token: "good", sessionId: s1, resumeToken: t1, lastSeq: 0 }),
    );
    assert.strictEqual(wRetry1.resumed, false);
    retry1.close();
  });
});

/* ---------------- FIX.md item 5: error message leakage ---------------- */

test("item 5: action throw — wire sees internal / 'internal error' + errorId; hook gets the original", async () => {
  const seen: { error: unknown; ctx: unknown; errorId: string }[] = [];
  const server = createRestlessServer({
    onHandlerError: (error, ctx, errorId) => {
      seen.push({ error, ctx, errorId });
    },
  });
  const boom = new Error("SELECT * FROM users WHERE password = 'hunter2' — /var/db/secret.sql:42");
  server.action("boom", () => {
    throw boom;
  });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    raw.send({ type: "action", id: "a1", name: "boom", args: {}, idempotencyKey: "k1" });
    const err = await raw.waitFor((f) => f.type === "error" && f.id === "a1", "internal error");
    assert.strictEqual(err.type, "error");
    assert.strictEqual(err.code, "internal");
    assert.strictEqual(err.message, "internal error");
    assert.ok(!err.message.includes("hunter2") && !err.message.includes("secret.sql"));
    const errorId = (err as ErrorFrame).errorId;
    assert.strictEqual(typeof errorId, "string");
    assert.ok((errorId as string).length > 0);
    assert.strictEqual(seen.length, 1);
    assert.strictEqual(seen[0].error, boom);
    assert.strictEqual(seen[0].errorId, errorId);
    raw.close();
  });
});

test("item 5: live query throw at subscribe — same genericisation, RestlessError passes through", async () => {
  const seen: unknown[] = [];
  const server = createRestlessServer({
    onHandlerError: (error) => {
      seen.push(error);
    },
  });
  server.live("boom", () => {
    throw new Error("db connection string postgres://admin:s3cret@internal:5432");
  });
  server.live("missing", () => {
    throw new RestlessError("not_found", "no such widget");
  });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    raw.send({ type: "subscribe", id: "s1", query: "boom", args: {} });
    const err = await raw.waitFor((f) => f.type === "error" && f.id === "s1", "internal error");
    assert.strictEqual(err.type === "error" && err.code, "internal");
    assert.strictEqual(err.type === "error" && err.message, "internal error");
    assert.ok(!err.type || !(err as ErrorFrame).message.includes("s3cret"));
    assert.strictEqual(typeof (err as ErrorFrame).errorId, "string");
    assert.strictEqual(seen.length, 1);

    raw.send({ type: "subscribe", id: "s2", query: "missing", args: {} });
    const err2 = await raw.waitFor((f) => f.type === "error" && f.id === "s2", "not_found");
    assert.strictEqual(err2.type === "error" && err2.code, "not_found");
    assert.strictEqual(err2.type === "error" && err2.message, "no such widget");
    assert.strictEqual((err2 as ErrorFrame).errorId, undefined);
    assert.strictEqual(seen.length, 1, "RestlessError does not call the hook");
    raw.close();
  });
});

test("item 5: authorize throw — wire sees forbidden / 'not allowed' + errorId; hook gets the original", async () => {
  const seen: { error: unknown; errorId: string }[] = [];
  const server = createRestlessServer({
    auth: () => ({ id: "u1", role: "user" }),
    onHandlerError: (error, _ctx, errorId) => {
      seen.push({ error, errorId });
    },
  });
  const boom = new Error("auth service blew up: /etc/auth/keys.pem unreadable");
  server.live("guarded", () => 42, {
    authorize: () => {
      throw boom;
    },
  });
  server.action("guardedAction", () => "ok", {
    authorize: () => {
      throw boom;
    },
  });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello({ token: "t" });
    raw.send({ type: "subscribe", id: "s1", query: "guarded", args: {} });
    const err = await raw.waitFor((f) => f.type === "error" && f.id === "s1", "forbidden");
    assert.strictEqual(err.type === "error" && err.code, "forbidden");
    assert.strictEqual(err.type === "error" && err.message, "not allowed");
    assert.ok(!(err as ErrorFrame).message.includes("keys.pem"));
    assert.strictEqual(typeof (err as ErrorFrame).errorId, "string");

    raw.send({ type: "action", id: "a1", name: "guardedAction", args: {}, idempotencyKey: "k1" });
    const err2 = await raw.waitFor((f) => f.type === "error" && f.id === "a1", "forbidden action");
    assert.strictEqual(err2.type === "error" && err2.code, "forbidden");
    assert.strictEqual(err2.type === "error" && err2.message, "not allowed");
    assert.strictEqual(seen.length, 2);
    assert.strictEqual(seen[0].error, boom);
    assert.strictEqual(seen[0].errorId, (err as ErrorFrame).errorId);
    assert.strictEqual(seen[1].errorId, (err2 as ErrorFrame).errorId);
    raw.close();
  });
});

test("item 5: exposeErrors true — original message reaches the wire (dev only)", async () => {
  const server = createRestlessServer({ exposeErrors: true });
  server.action("boom", () => {
    throw new Error("original dev message");
  });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    raw.send({ type: "action", id: "a1", name: "boom", args: {}, idempotencyKey: "k1" });
    const err = await raw.waitFor((f) => f.type === "error" && f.id === "a1", "exposed error");
    assert.strictEqual(err.type === "error" && err.code, "internal");
    assert.strictEqual(err.type === "error" && err.message, "original dev message");
    assert.strictEqual(typeof (err as ErrorFrame).errorId, "string");
    raw.close();
  });
});

test("item 5: onHandlerError defaults to console.error and a throwing hook does not break the request", async () => {
  const server = createRestlessServer({
    onHandlerError: () => {
      throw new Error("hook itself is broken");
    },
  });
  server.action("boom", () => {
    throw new Error("original");
  });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    raw.send({ type: "action", id: "a1", name: "boom", args: {}, idempotencyKey: "k1" });
    const err = await raw.waitFor((f) => f.type === "error" && f.id === "a1", "internal error");
    assert.strictEqual(err.type === "error" && err.code, "internal");
    assert.strictEqual(err.type === "error" && err.message, "internal error");
    raw.close();
  });
});
