import { test } from "node:test";
import assert from "node:assert";
import { WebSocket } from "ws";
import type { ServerFrame } from "@geltraxgt/restless-protocol";
import {
  createMemoryStores,
  createRestlessServer,
  type RestlessServer,
} from "../src/index.js";

/* Raw frame-level client for wire checks (same shape as server.test.ts). */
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

  waitFor(pred: (f: ServerFrame) => boolean, what = "frame", timeoutMs = 3000): Promise<ServerFrame> {
    const existing = this.frames.find(pred);
    if (existing) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`timed out waiting for ${what}; got ${JSON.stringify(this.frames)}`)), timeoutMs);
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
    this.send({ type: "hello", protocol: 1, token: "good", ...extra });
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

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/** Server with an authorize gate that tests can flip mid-run. */
function authzServer(opts: Parameters<typeof createRestlessServer>[0] = {}) {
  const state = { tasks: [] as { id: number; title: string }[], secretValue: 42 };
  let revoked = false;
  let authorizeCalls = 0;
  const server = createRestlessServer({
    auth: (token) => (token === "good" ? { id: "u1", role: "user" } : token === "admin" ? { id: "root", role: "admin" } : null),
    ...opts,
  });
  server.live("tasks", () => state.tasks);
  server.live("secret", () => state.secretValue, {
    authorize: () => {
      authorizeCalls++;
      return !revoked;
    },
  });
  // Same authorize gate, but a shared live query (FIX.md item 16):
  // the publish path runs the handler once per group, never through
  // recomputeNow, so the item-4 publish-time re-check must live in
  // the shared path too.
  server.live("sharedSecret", () => state.secretValue, {
    shared: true,
    authorize: () => {
      authorizeCalls++;
      return !revoked;
    },
  });
  server.action("createTask", (args: { title: string }) => {
    const task = { id: state.tasks.length + 1, title: args.title };
    state.tasks.push(task);
    return task;
  });
  return {
    server,
    state,
    setRevoked: (v: boolean) => {
      revoked = v;
    },
    authorizeCalls: () => authorizeCalls,
  };
}

test("item4: revoke mid-stream stops diffs and reports forbidden", async () => {
  const { server, state, setRevoked } = authzServer();
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    raw.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    await raw.waitFor((f) => f.type === "snapshot" && f.id === "s1", "tasks snapshot");
    raw.send({ type: "subscribe", id: "s2", query: "secret", args: {} });
    await raw.waitFor((f) => f.type === "snapshot" && f.id === "s2", "secret snapshot");

    setRevoked(true);
    const revokedCount = await server.revoke("u1");
    assert.strictEqual(revokedCount, 1, "exactly the secret subscription is revoked");
    const err = await raw.waitFor(
      (f) => f.type === "error" && f.id === "s2" && f.code === "forbidden",
      "forbidden for s2",
    );
    assert.strictEqual(err.type, "error");
    assert.strictEqual(err.type === "error" && err.code, "forbidden");

    // No more diffs for the revoked subscription, but others keep flowing.
    state.secretValue = 43;
    state.tasks.push({ id: 1, title: "after" });
    await server.publish();
    await sleep(150);
    assert.ok(
      !raw.frames.some((f) => f.type === "diff" && f.id === "s2"),
      "no diff for revoked s2",
    );
    assert.ok(
      raw.frames.some((f) => f.type === "diff" && f.id === "s1"),
      "tasks diff still flows",
    );
    raw.close();
  });
});

test("item4: revoke by predicate only touches matching users", async () => {
  const { server, setRevoked } = authzServer();
  await withServer(server, async (url) => {
    const a = new Raw(url);
    await a.open();
    await a.hello(); // u1
    a.send({ type: "subscribe", id: "s2", query: "secret", args: {} });
    await a.waitFor((f) => f.type === "snapshot" && f.id === "s2", "u1 secret snapshot");

    const b = new Raw(url);
    await b.open();
    await b.hello({ token: "admin" }); // root
    b.send({ type: "subscribe", id: "s2", query: "secret", args: {} });
    await b.waitFor((f) => f.type === "snapshot" && f.id === "s2", "root secret snapshot");

    setRevoked(true);
    // Predicate over ctx.user: only the admin.
    const revokedCount = await server.revoke((user) => (user as { role: string }).role === "admin");
    assert.strictEqual(revokedCount, 1);
    await b.waitFor(
      (f) => f.type === "error" && f.id === "s2" && f.code === "forbidden",
      "forbidden for admin",
    );
    await sleep(100);
    assert.ok(
      !a.frames.some((f) => f.type === "error" && f.code === "forbidden"),
      "u1 is untouched",
    );
    a.close();
    b.close();
  });
});

test("item4: resume after revocation gets forbidden, replay withholds the sub", async () => {
  const { server, setRevoked } = authzServer();
  await withServer(server, async (url) => {
    const first = new Raw(url);
    await first.open();
    const welcome = await first.hello({ capabilities: {} });
    assert.strictEqual(welcome.type, "welcome");
    first.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    await first.waitFor((f) => f.type === "snapshot" && f.id === "s1", "tasks snapshot");
    first.send({ type: "subscribe", id: "s2", query: "secret", args: {} });
    const secretSnap = await first.waitFor(
      (f) => f.type === "snapshot" && f.id === "s2",
      "secret snapshot",
    );
    assert.strictEqual(secretSnap.type === "snapshot" && secretSnap.seq, 2);
    const sessionId = welcome.type === "welcome" ? welcome.sessionId : "";
    const resumeToken = welcome.type === "welcome" ? (welcome as { resumeToken?: string }).resumeToken ?? "" : "";
    first.close();
    await sleep(30);

    setRevoked(true);
    const second = new Raw(url);
    await second.open();
    // lastSeq 0: nothing applied, so everything buffered replays.
    const welcome2 = await second.hello({ sessionId, resumeToken, lastSeq: 0, capabilities: {} });
    assert.strictEqual(welcome2.type === "welcome" && welcome2.resumed, true);
    // replayUntilSeq is the highest seq actually replayed (the
    // tasks snapshot, seq 1) — not the withheld secret snapshot.
    assert.strictEqual(
      welcome2.type === "welcome" && (welcome2 as { replayUntilSeq?: number }).replayUntilSeq,
      1,
    );
    await second.waitFor(
      (f) => f.type === "error" && f.id === "s2" && f.code === "forbidden",
      "forbidden for revoked s2 on resume",
    );
    const replay = await second.waitFor((f) => f.type === "snapshot" && f.id === "s1", "replayed tasks snapshot");
    assert.strictEqual(replay.type, "snapshot");
    await sleep(150);
    assert.ok(
      !second.frames.some((f) => (f.type === "snapshot" || f.type === "diff") && f.id === "s2"),
      "no replayed frame for revoked s2",
    );
    second.close();
  });
});

test("item4: resume re-check also runs for sessions restored from stores", async () => {
  const stores = createMemoryStores();
  const state = { secretValue: 42 };
  let revokedA = false;
  const serverA = createRestlessServer({
    auth: (token) => (token === "good" ? { id: "u1", role: "user" } : null),
    stores,
  });
  serverA.live("secret", () => state.secretValue, {
    authorize: () => !revokedA,
  });
  const { port } = await serverA.listen(0);
  const url = `ws://127.0.0.1:${port}/restless`;
  let sessionId = "";
  let resumeToken = "";
  try {
    const first = new Raw(url);
    await first.open();
    const welcome = await first.hello({ capabilities: {} });
    first.send({ type: "subscribe", id: "s2", query: "secret", args: {} });
    await first.waitFor((f) => f.type === "snapshot" && f.id === "s2", "secret snapshot");
    sessionId = welcome.type === "welcome" ? welcome.sessionId : "";
    resumeToken = welcome.type === "welcome" ? (welcome as { resumeToken?: string }).resumeToken ?? "" : "";
    first.close();
    await sleep(30);
  } finally {
    await serverA.close(); // flushStores persists the session
  }

  // Node B shares the stores but its authorize now rejects.
  const serverB = createRestlessServer({
    auth: (token) => (token === "good" ? { id: "u1", role: "user" } : null),
    stores,
  });
  serverB.live("secret", () => state.secretValue, {
    authorize: () => false,
  });
  await withServer(serverB, async (urlB) => {
    const second = new Raw(urlB);
    await second.open();
    const welcome2 = await second.hello({ sessionId, resumeToken, lastSeq: 0, capabilities: {} });
    assert.strictEqual(welcome2.type === "welcome" && welcome2.resumed, true);
    await second.waitFor(
      (f) => f.type === "error" && f.id === "s2" && f.code === "forbidden",
      "forbidden on cross-node resume",
    );
    second.close();
  });
});

test("item4: default publish path does not call authorize; authorizeEvery publish does", async () => {
  // Default: subscribe calls authorize once; publishes never re-run it.
  {
    const { server, state, authorizeCalls } = authzServer();
    await withServer(server, async (url) => {
      const raw = new Raw(url);
      await raw.open();
      await raw.hello();
      raw.send({ type: "subscribe", id: "s2", query: "secret", args: {} });
      await raw.waitFor((f) => f.type === "snapshot" && f.id === "s2", "secret snapshot");
      assert.strictEqual(authorizeCalls(), 1);
      state.secretValue = 7;
      await server.publish();
      await server.publish();
      assert.strictEqual(authorizeCalls(), 1, "publish must not re-run authorize by default");
      raw.close();
    });
  }
  // Opt-in: every publish re-checks, and a failure removes the sub.
  {
    const { server, state, setRevoked, authorizeCalls } = authzServer({ authorizeEvery: "publish" });
    await withServer(server, async (url) => {
      const raw = new Raw(url);
      await raw.open();
      await raw.hello();
      raw.send({ type: "subscribe", id: "s2", query: "secret", args: {} });
      await raw.waitFor((f) => f.type === "snapshot" && f.id === "s2", "secret snapshot");
      assert.strictEqual(authorizeCalls(), 1);
      state.secretValue = 8;
      await server.publish();
      assert.strictEqual(authorizeCalls(), 2, "publish re-runs authorize with the opt-in");
      // The step-2 diff must have landed client-side before we mark
      // the frame list, or it would look like a post-revoke diff.
      await raw.waitFor((f) => f.type === "diff" && f.id === "s2", "diff for 8");
      const framesBeforeRevoke = raw.frames.length;
      setRevoked(true);
      state.secretValue = 9;
      await server.publish();
      await raw.waitFor(
        (f) => f.type === "error" && f.id === "s2" && f.code === "forbidden",
        "forbidden from authorizeEvery publish",
      );
      assert.ok(
        !raw.frames.slice(framesBeforeRevoke).some((f) => f.type === "diff" && f.id === "s2"),
        "no diff after the publish-time revocation",
      );
      raw.close();
    });
  }
});

test("item4: authorizeEvery publish also re-checks shared subscriptions", async () => {
  // The shared publish path (FIX.md item 16) never runs recomputeNow,
  // so the opt-in publish-time re-check must live there too: a shared
  // subscription whose authorize now fails is removed with `forbidden`
  // and gets no further diffs, exactly like a non-shared one.
  const { server, state, setRevoked, authorizeCalls } = authzServer({ authorizeEvery: "publish" });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    await raw.hello();
    raw.send({ type: "subscribe", id: "s1", query: "sharedSecret", args: {} });
    await raw.waitFor((f) => f.type === "snapshot" && f.id === "s1", "shared snapshot");
    assert.strictEqual(authorizeCalls(), 1);
    state.secretValue = 8;
    await server.publish();
    assert.strictEqual(authorizeCalls(), 2, "shared publish re-runs authorize with the opt-in");
    await raw.waitFor((f) => f.type === "diff" && f.id === "s1", "shared diff for 8");
    const framesBeforeRevoke = raw.frames.length;
    setRevoked(true);
    state.secretValue = 9;
    await server.publish();
    await raw.waitFor(
      (f) => f.type === "error" && f.id === "s1" && f.code === "forbidden",
      "forbidden from shared authorizeEvery publish",
    );
    assert.ok(
      !raw.frames.slice(framesBeforeRevoke).some((f) => f.type === "diff" && f.id === "s1"),
      "no shared diff after the publish-time revocation",
    );
    raw.close();
  });
});

test("item4: revoke on a disconnected session reports forbidden on resume", async () => {
  const { server, setRevoked } = authzServer();
  await withServer(server, async (url) => {
    const first = new Raw(url);
    await first.open();
    const welcome = await first.hello({ capabilities: {} });
    first.send({ type: "subscribe", id: "s2", query: "secret", args: {} });
    await first.waitFor((f) => f.type === "snapshot" && f.id === "s2", "secret snapshot");
    const sessionId = welcome.type === "welcome" ? welcome.sessionId : "";
    const resumeToken = welcome.type === "welcome" ? (welcome as { resumeToken?: string }).resumeToken ?? "" : "";
    first.close();
    await sleep(30);

    setRevoked(true);
    // No socket to tell: revoke marks the subscription; nothing is
    // sent until the client comes back.
    const revokedCount = await server.revoke("u1");
    assert.strictEqual(revokedCount, 1);

    const second = new Raw(url);
    await second.open();
    const welcome2 = await second.hello({ sessionId, resumeToken, lastSeq: 0, capabilities: {} });
    assert.strictEqual(welcome2.type === "welcome" && welcome2.resumed, true);
    await second.waitFor(
      (f) => f.type === "error" && f.id === "s2" && f.code === "forbidden",
      "forbidden on resume after disconnected revoke",
    );
    second.close();
  });
});

test("item8: resumed welcome carries replayUntilSeq; empty replay names lastSeq", async () => {
  const { server, state } = authzServer();
  await withServer(server, async (url) => {
    const first = new Raw(url);
    await first.open();
    const welcome = await first.hello({ capabilities: {} });
    first.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    const snap = await first.waitFor((f) => f.type === "snapshot" && f.id === "s1", "snapshot");
    const sessionId = welcome.type === "welcome" ? welcome.sessionId : "";
    const resumeToken = welcome.type === "welcome" ? (welcome as { resumeToken?: string }).resumeToken ?? "" : "";
    const snapSeq = snap.type === "snapshot" ? snap.seq : 0;
    first.close();
    await sleep(30);

    // Mutate while away so there is something to replay.
    state.tasks.push({ id: 1, title: "while away" });
    await server.publish();

    const second = new Raw(url);
    await second.open();
    const welcome2 = await second.hello({ sessionId, resumeToken, lastSeq: snapSeq, capabilities: {} });
    assert.strictEqual(welcome2.type === "welcome" && welcome2.resumed, true);
    const replayedDiff = await second.waitFor((f) => f.type === "diff" && f.id === "s1", "replayed diff");
    assert.strictEqual(
      welcome2.type === "welcome" && (welcome2 as { replayUntilSeq?: number }).replayUntilSeq,
      replayedDiff.type === "diff" ? replayedDiff.seq : -1,
      "replayUntilSeq is the highest replayed seq",
    );
    second.close();
    await sleep(30);

    // Nothing to replay: replayUntilSeq is the client's own lastSeq.
    const third = new Raw(url);
    await third.open();
    const welcome3 = await third.hello({ sessionId, resumeToken, lastSeq: 2, capabilities: {} });
    assert.strictEqual(welcome3.type === "welcome" && welcome3.resumed, true);
    assert.strictEqual(
      welcome3.type === "welcome" && (welcome3 as { replayUntilSeq?: number }).replayUntilSeq,
      2,
    );
    third.close();
  });
});

test("item6: hello clientId scopes anonymous idempotency across sessions", async () => {
  const server = createRestlessServer(); // no auth: anonymous
  let runs = 0;
  server.action("bump", () => ++runs);
  await withServer(server, async (url) => {
    const a = new Raw(url);
    await a.open();
    await a.hello({ clientId: "client-1" });
    a.send({ type: "action", id: "a1", name: "bump", args: {}, idempotencyKey: "k1" });
    const ack1 = await a.waitFor((f) => f.type === "ack" && f.id === "a1", "ack 1");
    assert.strictEqual(ack1.type === "ack" && ack1.result, 1);
    a.close();
    await sleep(30);

    // Fresh session, same clientId, same key: deduped, handler not re-run.
    const b = new Raw(url);
    await b.open();
    await b.hello({ clientId: "client-1" });
    b.send({ type: "action", id: "a2", name: "bump", args: {}, idempotencyKey: "k1" });
    const ack2 = await b.waitFor((f) => f.type === "ack" && f.id === "a2", "ack 2");
    assert.strictEqual(ack2.type === "ack" && ack2.result, 1);
    assert.strictEqual(runs, 1, "same clientId dedupes across sessions");
    b.close();
    await sleep(30);

    // A different clientId is a different scope: runs again.
    const c = new Raw(url);
    await c.open();
    await c.hello({ clientId: "client-2" });
    c.send({ type: "action", id: "a3", name: "bump", args: {}, idempotencyKey: "k1" });
    const ack3 = await c.waitFor((f) => f.type === "ack" && f.id === "a3", "ack 3");
    assert.strictEqual(ack3.type === "ack" && ack3.result, 2);
    assert.strictEqual(runs, 2);
    c.close();
  });
});
