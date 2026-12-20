import { test } from "node:test";
import assert from "node:assert";
import { WebSocket, WebSocketServer } from "ws";
import { createRestlessServer, type RestlessServer } from "@geltraxgt/restless-server";
import {
  RestlessClient,
  type RestlessClientOptions,
  type StorageAdapter,
  type WebSocketImpl,
} from "../src/index.js";

const WS = WebSocket as unknown as WebSocketImpl;

interface Task {
  id: number;
  title: string;
  done: boolean;
}

function makeServer(opts: Parameters<typeof createRestlessServer>[0] = {}) {
  const state = {
    tasks: [] as Task[],
    nextId: 1,
    creates: 0,
    /** Server-side order of createTask runs. */
    order: [] as string[],
  };
  const server = createRestlessServer({
    auth: (token) => (token === "good" ? { id: "u1", role: "user" } : null),
    ...opts,
  });
  server.live("tasks", () => state.tasks);
  server.action("createTask", (args: { title: string }) => {
    state.creates++;
    state.order.push(args.title);
    const task = { id: state.nextId++, title: args.title, done: false };
    state.tasks.push(task);
    return task;
  });
  return { server, state };
}

async function start(server: RestlessServer, port = 0): Promise<{ url: string; port: number }> {
  const { port: actual } = await server.listen(port);
  return { url: `ws://127.0.0.1:${actual}/restless`, port: actual };
}

function client(url: string, opts: RestlessClientOptions = {}) {
  return new RestlessClient(url, {
    token: "good",
    WebSocketImpl: WS,
    reconnect: { initialDelayMs: 50, maxDelayMs: 200 },
    ...opts,
  });
}

async function waitFor(pred: () => boolean, what: string, timeoutMs = 5000): Promise<void> {
  const startAt = Date.now();
  while (!pred()) {
    if (Date.now() - startAt > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

function memoryStorage(): StorageAdapter & { map: Map<string, string> } {
  const map = new Map<string, string>();
  return {
    map,
    getItem: (k) => map.get(k) ?? null,
    setItem: (k, v) => void map.set(k, v),
    removeItem: (k) => void map.delete(k),
  };
}

/** WebSocketImpl wrapper that records every frame the client sends. */
function recordingWS(sent: string[]): WebSocketImpl {
  return class extends WebSocket {
    constructor(url: string) {
      super(url);
      const origSend = this.send.bind(this);
      (this as unknown as { send: (data: string) => void }).send = (data: string) => {
        sent.push(String(data));
        origSend(data);
      };
    }
  } as unknown as WebSocketImpl;
}

test("item6: first connect does not fire onSessionReset; statuses are connecting/connected", async () => {
  const { server } = makeServer();
  const { url } = await start(server);
  const statuses: string[] = [];
  let resets = 0;
  const c = client(url, {
    onStatus: (s) => void statuses.push(s),
    onSessionReset: () => void resets++,
  });
  try {
    await c.connect();
    assert.strictEqual(resets, 0, "no reset on first connect");
    assert.ok(statuses.includes("connecting"));
    assert.ok(statuses.includes("connected"));
    assert.ok(!statuses.includes("reset") && !statuses.includes("resumed"));
  } finally {
    c.close();
    await server.close();
  }
});

test("item6: clientId is stable across client instances sharing storage", async () => {
  const { server } = makeServer();
  const { url } = await start(server);
  const storage = memoryStorage();
  const a = client(url, { storage });
  const b = client(url, { storage });
  try {
    assert.ok(a.clientId.length > 0);
    assert.strictEqual(a.clientId, b.clientId, "same storage -> same clientId");
    assert.strictEqual(storage.map.get("restless.clientId"), a.clientId);
  } finally {
    a.close();
    b.close();
    await server.close();
  }
});

test("item6: server restart fires hook once; hook call jumps the queue; queued actions flush after it", async () => {
  const first = makeServer();
  const { url, port } = await start(first.server);
  const sent: string[] = [];
  const statuses: string[] = [];
  const events: string[] = [];
  let resets = 0;
  let hookOrder = -1;
  const c = client(url, {
    WebSocketImpl: recordingWS(sent),
    onStatus: (s) => void statuses.push(s),
    onSessionReset: async ({ previousSessionId, newSessionId }) => {
      resets++;
      assert.ok(previousSessionId.length > 0);
      assert.ok(newSessionId.length > 0 && newSessionId !== previousSessionId);
      hookOrder = first.state.order.length + 100; // marker: hook ran before any post-restart run
      events.push("hook");
      // Session-scoped setup inside the hook jumps the outbox.
      await c.call("createTask", { title: "hook-first" }, { bypassOutbox: true });
      events.push("hook-done");
    },
  });
  try {
    await c.connect();
    const sub = c.live<Task[]>("tasks", {}, () => undefined);
    await waitFor(() => sub.get() !== undefined, "snapshot");
    await c.call("createTask", { title: "before" });
    assert.deepStrictEqual(
      first.state.order,
      ["before"],
      "sanity: pre-restart action ran",
    );

    // Kill the server: sessions do not survive (in-memory).
    await first.server.close();
    await waitFor(() => !c.connected, "disconnect", 5000);

    // Queue an action while down; it must wait for the hook + replay.
    const queued = c.call("createTask", { title: "queued" });

    // Restart on the same port with fresh state.
    const second = makeServer();
    await start(second.server, port);
    await queued;
    assert.strictEqual(resets, 1, "hook fires exactly once");
    assert.ok(statuses.includes("reset"), `statuses saw reset: ${statuses.join(",")}`);
    assert.ok(statuses.includes("connected"));
    assert.deepStrictEqual(second.state.order, ["hook-first", "queued"]);
    assert.deepStrictEqual(events, ["hook", "hook-done"]);
    assert.ok(hookOrder >= 0);
    // Both hellos carried the same stable clientId.
    const hellos = sent
      .map((s) => JSON.parse(s) as { type?: string; clientId?: string })
      .filter((f) => f.type === "hello");
    assert.ok(hellos.length >= 2, `saw ${hellos.length} hellos`);
    assert.ok(hellos.every((h) => h.clientId === c.clientId));
    await second.server.close();
  } finally {
    c.close();
    await first.server.close().catch(() => undefined);
  }
});

test("item6: anonymous action queued across a restart is applied exactly once", async () => {
  // No auth: the dedupe scope is the stable clientId.
  const noAuth = (() => {
    const state = { tasks: [] as Task[], nextId: 1, creates: 0 };
    const server = createRestlessServer();
    server.live("tasks", () => state.tasks);
    server.action("createTask", (args: { title: string }) => {
      state.creates++;
      const task = { id: state.nextId++, title: args.title, done: false };
      state.tasks.push(task);
      return task;
    });
    return { server, state };
  })();
  const { url, port } = await start(noAuth.server);
  const storage = memoryStorage();
  const c = new RestlessClient(url, {
    WebSocketImpl: WS,
    storage,
    reconnect: { initialDelayMs: 50, maxDelayMs: 200 },
  });
  try {
    await c.connect();
    const clientIdBefore = c.clientId;
    await noAuth.server.close();
    await waitFor(() => !c.connected, "disconnect", 5000);

    const queued = c.call("createTask", { title: "once" });
    const second = (() => {
      const state = { tasks: [] as Task[], nextId: 1, creates: 0 };
      const server = createRestlessServer();
      server.live("tasks", () => state.tasks);
      server.action("createTask", (args: { title: string }) => {
        state.creates++;
        const task = { id: state.nextId++, title: args.title, done: false };
        state.tasks.push(task);
        return task;
      });
      return { server, state };
    })();
    await start(second.server, port);
    const created = await queued;
    assert.deepStrictEqual(created, { id: 1, title: "once", done: false });
    assert.strictEqual(second.state.creates, 1, "applied exactly once after the restart");
    assert.strictEqual(c.clientId, clientIdBefore, "clientId survives the restart");
    await second.server.close();
  } finally {
    c.close();
    await noAuth.server.close().catch(() => undefined);
  }
});

test("item6: onSessionReset timeout does not block the outbox", async () => {
  const first = makeServer();
  const { url, port } = await start(first.server);
  const errors: Error[] = [];
  const c = client(url, {
    sessionResetTimeoutMs: 100,
    onError: (e) => void errors.push(e),
    // Never resolves: the client must continue after the timeout.
    onSessionReset: () => new Promise<void>(() => undefined),
  });
  try {
    await c.connect();
    await first.server.close();
    await waitFor(() => !c.connected, "disconnect", 5000);
    const queued = c.call("createTask", { title: "after-timeout" });
    const second = makeServer();
    await start(second.server, port);
    const created = await queued;
    assert.deepStrictEqual(created, { id: 1, title: "after-timeout", done: false });
    assert.ok(
      errors.some((e) => e.message.includes("timed out")),
      `timeout reported via onError: ${errors.map((e) => e.message).join("; ")}`,
    );
    assert.strictEqual(second.state.creates, 1);
    await second.server.close();
  } finally {
    c.close();
    await first.server.close().catch(() => undefined);
  }
});

test("item8: actions queued offline are sent only after replayed diffs are applied", async () => {
  const { server, state } = makeServer();
  const { url } = await start(server);
  const events: string[] = [];
  const c = client(url);
  try {
    await c.connect();
    const sub = c.live<Task[]>("tasks", {}, (tasks) => {
      events.push(`seen:${tasks.map((t) => t.title).join(",")}`);
    });
    await waitFor(() => sub.get() !== undefined, "snapshot");
    await c.call("createTask", { title: "first" });
    assert.deepStrictEqual(sub.get()?.map((t) => t.title), ["first"]);

    // Drop the socket; the session (and its replay buffer) survives.
    c.disconnect();
    await waitFor(() => !c.connected, "disconnect", 5000);

    // Mutate while away: a diff is buffered for the replay.
    state.tasks.push({ id: 99, title: "while-away", done: false });
    await server.publish("tasks");

    // Queue an action offline; it must not run until the replay lands.
    const queued = c.call("createTask", { title: "after-replay" });
    await queued;
    events.push("acked");
    const ackIndex = events.indexOf("acked");
    const replaySeen = events
      .slice(0, ackIndex)
      .some((e) => e.includes("while-away"));
    assert.ok(replaySeen, `replayed diff applied before ack; events: ${events.join(" | ")}`);
    assert.deepStrictEqual(sub.get()?.map((t) => t.title), ["first", "while-away", "after-replay"]);
  } finally {
    c.close();
    await server.close();
  }
});

test("item8: old server without replayUntilSeq resolves connect immediately", async () => {
  // Minimal fake server: speaks the wire but never sends replayUntilSeq.
  let helloCount = 0;
  const wss = new WebSocketServer({ port: 0 });
  const address = wss.address();
  const port = typeof address === "object" && address ? address.port : 0;
  const url = `ws://127.0.0.1:${port}/restless`;
  wss.on("connection", (socket) => {
    socket.on("message", (raw) => {
      const frame = JSON.parse(raw.toString()) as { type: string; id?: string };
      if (frame.type === "hello") {
        helloCount++;
        socket.send(JSON.stringify({
          type: "welcome",
          sessionId: helloCount === 1 ? "old-1" : "old-2",
          seq: 0,
          resumed: false,
        }));
      } else if (frame.type === "subscribe") {
        socket.send(JSON.stringify({
          type: "snapshot", id: frame.id, query: "tasks", args: {}, data: [], seq: 1,
        }));
      } else if (frame.type === "action") {
        socket.send(JSON.stringify({ type: "ack", id: frame.id, result: "ok", seq: 2 }));
      }
    });
  });
  let resets = 0;
  const c = client(url, { onSessionReset: () => void resets++ });
  try {
    // Fresh connect: no replayUntilSeq, connect() resolves at once.
    await c.connect();
    const sub = c.live<Task[]>("tasks", {}, () => undefined);
    await waitFor(() => sub.get() !== undefined, "fake snapshot");
    assert.strictEqual(resets, 0);

    // Second hello gets a different sessionId (a reset) and still
    // no replayUntilSeq: the hook fires and the client reconnects
    // on its own (background reconnect, no connect() call).
    c.disconnect();
    await waitFor(() => resets === 1, "reset hook on old server", 5000);
    await waitFor(() => c.connected, "reconnected to old server", 5000);
    const created = await c.call("x", {});
    assert.strictEqual(created, "ok");
  } finally {
    // Client first: wss.close() waits for open connections, so
    // closing the server first would deadlock. Guarded: if the
    // client constructor threw, `c` is unassigned.
    try {
      c.close();
    } catch {
      /* constructor threw; nothing to close */
    }
    await new Promise<void>((resolve) => wss.close(() => resolve()));
  }
});

test("item4: forbidden error for a subscription clears its replica and reports via onError", async () => {
  const { server, state } = (() => {
    const s = { tasks: [] as Task[], secretValue: 42, revoked: false };
    const srv = createRestlessServer({
      auth: (token) => (token === "good" ? { id: "u1", role: "user" } : null),
    });
    srv.live("tasks", () => s.tasks);
    srv.live("secret", () => s.secretValue, {
      authorize: () => !s.revoked,
    });
    return { server: srv, state: s };
  })();
  const { url } = await start(server);
  const errors: { code: string; id?: string }[] = [];
  const c = client(url, {
    onError: (e, frame) => void errors.push({ code: e.code, id: frame.id }),
  });
  try {
    await c.connect();
    const seen: number[] = [];
    const secret = c.live<number>("secret", {}, (v) => void seen.push(v));
    await waitFor(() => secret.get() !== undefined, "secret snapshot");
    assert.strictEqual(secret.get(), 42);

    state.revoked = true;
    await server.revoke("u1");
    await waitFor(
      () => errors.some((e) => e.code === "forbidden" && e.id === secret.id),
      "forbidden via onError",
    );
    assert.strictEqual(secret.get(), undefined, "replica cleared after forbidden");
    assert.ok(seen.length >= 1 && seen[0] === 42);

    // The tasks subscription is untouched.
    const tasks = c.live<Task[]>("tasks", {}, () => undefined);
    await waitFor(() => tasks.get() !== undefined, "tasks snapshot");
    assert.deepStrictEqual(tasks.get(), []);
  } finally {
    c.close();
    await server.close();
  }
});
