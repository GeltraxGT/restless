import { test } from "node:test";
import assert from "node:assert";
import { WebSocket } from "ws";
import { createRestlessServer, RestlessError, type RestlessServer } from "@geltraxgt/restless-server";
import {
  RestlessClient,
  type StorageAdapter,
  type WebSocketImpl,
  type WebSocketLike,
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
    slowRuns: 0,
    other: { n: 0 },
  };
  const server = createRestlessServer({
    auth: (token) => (token === "good" ? { id: "u1", role: "user" } : token === "admin" ? { id: "root", role: "admin" } : null),
    ...opts,
  });
  server.live("tasks", () => state.tasks);
  server.live("other", () => ({ n: state.other.n }));
  server.live("secret", () => 42, {
    authorize: (ctx) => (ctx.user as { role: string }).role === "admin",
  });
  server.action("createTask", (args: { title: string }) => {
    state.creates++;
    const task = { id: state.nextId++, title: args.title, done: false };
    state.tasks.push(task);
    return task;
  });
  server.action("toggleTask", (args: { id: number }) => {
    const task = state.tasks.find((t) => t.id === args.id);
    if (!task) throw new RestlessError("not_found", "no such task");
    task.done = !task.done;
    return task;
  });
  server.action("fail", () => {
    throw new RestlessError("conflict", "nope");
  });
  server.action("adminOnly", () => "done", {
    authorize: (ctx) => (ctx.user as { role: string }).role === "admin",
  });
  server.action("slowCreate", async (args: { title: string }) => {
    state.slowRuns++;
    await new Promise((r) => setTimeout(r, 150));
    const task = { id: state.nextId++, title: args.title, done: false };
    state.tasks.push(task);
    return task;
  });
  return { server, state };
}

async function start(server: RestlessServer): Promise<string> {
  const { port } = await server.listen(0);
  return `ws://127.0.0.1:${port}/restless`;
}

function client(url: string, opts: ConstructorParameters<typeof RestlessClient>[1] = {}) {
  return new RestlessClient(url, { token: "good", WebSocketImpl: WS, ...opts });
}

async function waitFor(pred: () => boolean, what: string, timeoutMs = 3000): Promise<void> {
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

/**
 * WebSocketImpl that drops the first standalone snapshot for one
 * query (a lossy-proxy stand-in): the client's replica for that
 * subscription then has no server data when the first diff arrives.
 * Also records every subscribe frame id sent, so the test can
 * assert the recovery re-subscribes exactly once.
 */
function droppingSocketImpl(
  dropQuery: string,
  dropped: { count: number },
  sentSubscribes: string[],
): WebSocketImpl {
  return class implements WebSocketLike {
    private inner: WebSocket;
    private handlers = new Map<string, Set<(event: never) => void>>();
    private droppedSnapshot = false;

    constructor(url: string) {
      this.inner = new WebSocket(url);
      this.inner.on("open", () => this.emit("open", {}));
      this.inner.on("message", (data) => {
        const text = data.toString();
        try {
          const frame = JSON.parse(text) as { type?: string; query?: string };
          if (!this.droppedSnapshot && frame.type === "snapshot" && frame.query === dropQuery) {
            this.droppedSnapshot = true;
            dropped.count++;
            return; // swallow: the client never sees this snapshot
          }
        } catch { /* pass unparseable frames through */ }
        this.emit("message", { data: text });
      });
      this.inner.on("close", () => this.emit("close", {}));
      this.inner.on("error", (err) => this.emit("error", err));
    }

    get readyState(): number {
      return this.inner.readyState;
    }
    send(data: string): void {
      try {
        const frame = JSON.parse(data) as { type?: string; id?: string };
        if (frame.type === "subscribe" && typeof frame.id === "string") {
          sentSubscribes.push(frame.id);
        }
      } catch { /* ignore */ }
      this.inner.send(data);
    }
    close(code?: number, reason?: string): void {
      this.inner.close(code, reason);
    }
    addEventListener(type: string, listener: (event: never) => void): void {
      let set = this.handlers.get(type);
      if (!set) {
        set = new Set();
        this.handlers.set(type, set);
      }
      set.add(listener);
    }
    removeEventListener(type: string, listener: (event: never) => void): void {
      this.handlers.get(type)?.delete(listener);
    }
    private emit(type: string, event: unknown): void {
      for (const fn of this.handlers.get(type) ?? []) fn(event as never);
    }
  } as unknown as WebSocketImpl;
}

test("dropped snapshot: diff for a no-data subscription re-subscribes once and the replica converges", async () => {
  const { server, state } = makeServer();
  const url = await start(server);
  try {
    const dropped = { count: 0 };
    const subscribes: string[] = [];
    const c = client(url, { WebSocketImpl: droppingSocketImpl("other", dropped, subscribes) });
    c.live("tasks", () => {});
    await c.connect();
    // Subscribe "other" after connect: its snapshot is standalone
    // (not in welcome) and the proxy drops it.
    const otherSub = c.live("other", () => {});
    await waitFor(() => dropped.count === 1, "first other snapshot dropped");
    assert.strictEqual(otherSub.get(), undefined, "no replica yet: snapshot was dropped");
    // The initial subscribe above is legitimate; only re-subscribes
    // after the drop count toward the "exactly once" assertion.
    subscribes.length = 0;

    // Two state changes, spaced so two diffs arrive: each diff has
    // no base to apply to, but the recovery must re-subscribe once.
    state.other.n = 1;
    await server.publish("other");
    await new Promise((r) => setTimeout(r, 50));
    state.other.n = 2;
    await server.publish("other");
    await waitFor(
      () => {
        const v = otherSub.get() as { n: number } | undefined;
        return v !== undefined && v.n === 2;
      },
      "replica converges after re-subscribe",
    );
    assert.deepStrictEqual(otherSub.get(), { n: 2 });
    assert.strictEqual(
      subscribes.filter((id) => id === otherSub.id).length,
      1,
      "exactly one recovery re-subscribe, no storm",
    );
    c.close();
  } finally {
    await server.close();
  }
});

test("snapshot, call, diff updates replica; doIt alias; ping", async () => {
  const { server } = makeServer();
  const url = await start(server);
  const c = client(url);
  try {
    await c.connect();
    assert.ok(c.connected);
    const seen: Task[][] = [];
    const sub = c.live<Task[]>("tasks", {}, (tasks) => seen.push(tasks));
    await waitFor(() => sub.get() !== undefined, "snapshot");
    assert.deepStrictEqual(sub.get(), []);

    const created = await c.call<Task>("createTask", { title: "first" });
    assert.deepStrictEqual(created, { id: 1, title: "first", done: false });
    // Diff arrives before ack, so the replica is already current.
    assert.deepStrictEqual(sub.get(), [{ id: 1, title: "first", done: false }]);

    await c.doIt("toggleTask", { id: 1 });
    assert.deepStrictEqual(sub.get(), [{ id: 1, title: "first", done: true }]);
    assert.ok(seen.length >= 3);
    await c.ping();

    sub.unsubscribe();
    await c.call("createTask", { title: "unseen" });
    assert.strictEqual(sub.get()?.length, 1);
  } finally {
    c.close();
    await server.close();
  }
});

test("two clients: B sees A's action as a diff", async () => {
  const { server } = makeServer();
  const url = await start(server);
  const a = client(url);
  const b = client(url);
  try {
    await Promise.all([a.connect(), b.connect()]);
    const subB = b.live<Task[]>("tasks", {}, () => {});
    await waitFor(() => subB.get() !== undefined, "b snapshot");
    await a.call("createTask", { title: "from A" });
    await waitFor(() => (subB.get()?.length ?? 0) === 1, "b diff");
    assert.strictEqual(subB.get()?.[0].title, "from A");
  } finally {
    a.close();
    b.close();
    await server.close();
  }
});

test("auth: bad token rejects connect; authorize forbidden for action and live", async () => {
  const { server } = makeServer();
  const url = await start(server);
  const bad = client(url, { token: "wrong" });
  const errors: string[] = [];
  const c = client(url, { onError: (e) => errors.push(e.code) });
  try {
    await assert.rejects(
      bad.connect(),
      (e: unknown) => e instanceof RestlessError && e.code === "unauthorized",
    );
    await c.connect();
    await assert.rejects(
      c.call("adminOnly", {}),
      (e: unknown) => e instanceof RestlessError && e.code === "forbidden",
    );
    c.live("secret", {}, () => {});
    await waitFor(() => errors.includes("forbidden"), "live forbidden onError");
    await assert.rejects(
      c.call("noSuchAction", {}),
      (e: unknown) => e instanceof RestlessError && e.code === "not_found",
    );
  } finally {
    bad.close();
    c.close();
    await server.close();
  }
});

test("idempotent duplicate call runs handler once", async () => {
  const { server, state } = makeServer();
  const url = await start(server);
  const c = client(url);
  try {
    await c.connect();
    const first = await c.call<Task>("createTask", { title: "once" }, { idempotencyKey: "dup-1" });
    const second = await c.call<Task>("createTask", { title: "twice" }, { idempotencyKey: "dup-1" });
    assert.deepStrictEqual(second, first);
    assert.strictEqual(state.creates, 1);
  } finally {
    c.close();
    await server.close();
  }
});

test("offline outbox: queued while disconnected, persisted, flushed on reconnect", async () => {
  const { server, state } = makeServer();
  const url = await start(server);
  const storage = memoryStorage();
  const c = client(url, {
    storage,
    reconnect: { initialDelayMs: 300, maxDelayMs: 300 },
  });
  try {
    await c.connect();
    const sub = c.live<Task[]>("tasks", {}, () => {});
    await waitFor(() => sub.get() !== undefined, "snapshot");

    c.disconnect();
    const pending = c.call<Task>("createTask", { title: "offline" });
    assert.strictEqual(c.outboxSize, 1);
    assert.ok(storage.map.size > 0, "outbox persisted to storage");
    assert.strictEqual(state.tasks.length, 0);

    const created = await pending; // resolves after auto-reconnect + flush + ack
    assert.strictEqual(created.title, "offline");
    assert.strictEqual(c.outboxSize, 0);
    assert.strictEqual(storage.map.size, 0, "persisted outbox cleared after ack");
    await waitFor(() => (sub.get()?.length ?? 0) === 1, "replica updated");
  } finally {
    c.close();
    await server.close();
  }
});

test("outbox restored from storage by a new client instance flushes on connect", async () => {
  const { server, state } = makeServer();
  const url = await start(server);
  const storage = memoryStorage();
  const first = client(url, { storage });
  const queued = first.call("createTask", { title: "from previous session" });
  queued.catch(() => { /* first client closes before ack */ });
  assert.strictEqual(first.outboxSize, 1);
  first.close();

  const second = client(url, { storage });
  try {
    assert.strictEqual(second.outboxSize, 1, "restored from storage");
    await second.connect();
    await waitFor(() => state.tasks.length === 1, "restored action executed");
    await waitFor(() => second.outboxSize === 0, "outbox drained");
    assert.strictEqual(state.tasks[0].title, "from previous session");
    assert.strictEqual(state.creates, 1);
  } finally {
    second.close();
    await server.close();
  }
});

test("resume replay: missed diffs replayed in order, no fresh snapshot needed", async () => {
  const { server, state } = makeServer();
  const url = await start(server);
  const c = client(url, { reconnect: { initialDelayMs: 500, maxDelayMs: 500 } });
  try {
    await c.connect();
    const seenLengths: number[] = [];
    const sub = c.live<Task[]>("tasks", {}, (tasks) => seenLengths.push(tasks.length));
    await waitFor(() => sub.get() !== undefined, "snapshot");

    c.disconnect();
    await new Promise((r) => setTimeout(r, 80)); // let the server see the close
    state.tasks.push({ id: 1, title: "away-1", done: false });
    await server.publish();
    state.tasks.push({ id: 2, title: "away-2", done: false });
    await server.publish();

    await waitFor(() => (sub.get()?.length ?? 0) === 2, "resumed replica", 5000);
    // Replay delivers each missed diff, so the intermediate length 1
    // was emitted too (a fresh snapshot would jump straight to 2).
    assert.ok(seenLengths.includes(1), `intermediate replay seen: ${seenLengths}`);
    assert.strictEqual(seenLengths[seenLengths.length - 1], 2);
  } finally {
    c.close();
    await server.close();
  }
});

test("resume impossible: client re-subscribes and gets fresh snapshot", async () => {
  const { server, state } = makeServer({ resumeBufferSize: 1 });
  const url = await start(server);
  const c = client(url, { reconnect: { initialDelayMs: 500, maxDelayMs: 500 } });
  try {
    await c.connect();
    const sub = c.live<Task[]>("tasks", {}, () => {});
    await waitFor(() => sub.get() !== undefined, "snapshot");
    c.disconnect();
    await new Promise((r) => setTimeout(r, 80));
    for (let i = 0; i < 3; i++) {
      state.tasks.push({ id: i, title: `t${i}`, done: false });
      await server.publish();
    }
    await waitFor(() => (sub.get()?.length ?? 0) === 3, "fresh snapshot replica", 5000);
    assert.deepStrictEqual(sub.get(), state.tasks);
  } finally {
    c.close();
    await server.close();
  }
});

test("optimistic: applied immediately, replaced by server state, no duplicate", async () => {
  const { server } = makeServer();
  const url = await start(server);
  const c = client(url);
  try {
    await c.connect();
    const emissions: Task[][] = [];
    const sub = c.live<Task[]>("tasks", {}, (tasks) => emissions.push(tasks));
    await waitFor(() => sub.get() !== undefined, "snapshot");

    const pending = c.call<Task>(
      "createTask",
      { title: "optimistic" },
      {
        optimistic: {
          query: "tasks",
          apply: (draft: Task[]) => {
            draft.push({ id: -1, title: "optimistic", done: false });
          },
        },
      },
    );
    // Visible before the server ack.
    assert.deepStrictEqual(sub.get(), [{ id: -1, title: "optimistic", done: false }]);

    const created = await pending;
    assert.strictEqual(created.id, 1);
    assert.deepStrictEqual(sub.get(), [{ id: 1, title: "optimistic", done: false }]);
    for (const emission of emissions) {
      assert.ok(emission.length <= 1, `no duplicate emission: ${JSON.stringify(emission)}`);
    }
  } finally {
    c.close();
    await server.close();
  }
});

test("optimistic rollback on error ack", async () => {
  const { server } = makeServer();
  const url = await start(server);
  const c = client(url);
  try {
    await c.connect();
    const sub = c.live<Task[]>("tasks", {}, () => {});
    await waitFor(() => sub.get() !== undefined, "snapshot");
    await c.call("createTask", { title: "real" });

    const pending = c.call(
      "fail",
      {},
      {
        optimistic: {
          query: "tasks",
          apply: (draft: Task[]) => {
            draft.push({ id: -1, title: "ghost", done: false });
          },
        },
      },
    );
    assert.strictEqual(sub.get()?.length, 2);
    await assert.rejects(
      pending,
      (e: unknown) => e instanceof RestlessError && e.code === "conflict",
    );
    assert.deepStrictEqual(sub.get(), [{ id: 1, title: "real", done: false }]);
  } finally {
    c.close();
    await server.close();
  }
});

test("chaos: disconnect mid-action, promise still resolves, handler runs once", async () => {
  const { server, state } = makeServer();
  const url = await start(server);
  const c = client(url, { reconnect: { initialDelayMs: 100, maxDelayMs: 100 } });
  try {
    await c.connect();
    const sub = c.live<Task[]>("tasks", {}, () => {});
    await waitFor(() => sub.get() !== undefined, "snapshot");

    const pending = c.call<Task>("slowCreate", { title: "chaos" });
    await new Promise((r) => setTimeout(r, 40)); // action in flight server-side
    c.disconnect();

    const created = await pending;
    assert.strictEqual(created.title, "chaos");
    assert.strictEqual(state.slowRuns, 1, "resend deduped by idempotency key");
    await waitFor(() => (sub.get()?.length ?? 0) === 1, "replica after chaos");
  } finally {
    c.close();
    await server.close();
  }
});

test("live args overload and get() before snapshot", async () => {
  const { server } = makeServer();
  const url = await start(server);
  const c = client(url);
  try {
    const sub = c.live<Task[]>("tasks", () => {});
    assert.strictEqual(sub.get(), undefined);
    await c.connect();
    await waitFor(() => sub.get() !== undefined, "snapshot after connect");
    assert.deepStrictEqual(sub.get(), []);
  } finally {
    c.close();
    await server.close();
  }
});
