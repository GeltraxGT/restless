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
    assert.ok(storage.map.get("restless.outbox"), "outbox persisted to storage");
    assert.strictEqual(state.tasks.length, 0);

    const created = await pending; // resolves after auto-reconnect + flush + ack
    assert.strictEqual(created.title, "offline");
    assert.strictEqual(c.outboxSize, 0);
    assert.strictEqual(storage.map.get("restless.outbox"), undefined, "persisted outbox cleared after ack");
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
  // random: () => 1 → the reconnect delay is the full 500 ms cap, so
  // both publishes below happen while disconnected and are replayed
  // frame-by-frame. With Math.random the jitter could reconnect before
  // the publishes, and the live path legitimately coalesces them into
  // one diff via the server's batch window (seen [0,2], not [0,1,2]).
  const c = client(url, { reconnect: { initialDelayMs: 500, maxDelayMs: 500, random: () => 1 } });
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

test("outbox coalesce: 40 offline keyed calls send 1 frame, older promises reject superseded", async () => {
  const { server, state } = makeServer();
  const url = await start(server);
  const storage = memoryStorage();
  const c = client(url, {
    storage,
    // random: () => 1 → the reconnect delay is the full 100 ms cap,
    // so the client cannot reconnect mid-test while we queue calls.
    reconnect: { initialDelayMs: 100, maxDelayMs: 100, random: () => 1 },
  });
  try {
    await c.connect();
    const sub = c.live<Task[]>("tasks", {}, () => {});
    await waitFor(() => sub.get() !== undefined, "snapshot");

    c.disconnect();
    await new Promise((r) => setTimeout(r, 80)); // let the socket close land
    const storedKey = (): string | undefined => {
      const stored = JSON.parse(storage.map.get("restless.outbox") ?? "[]") as {
        idempotencyKey?: string;
      }[];
      return stored[0]?.idempotencyKey;
    };
    const promises: Promise<unknown>[] = [];
    let firstKey: string | undefined;
    for (let i = 0; i < 40; i++) {
      const p = c.call("createTask", { title: `move-${i}` }, { coalesceKey: "move" });
      p.catch(() => { /* superseded rejections are asserted below */ });
      promises.push(p);
      if (i === 0) firstKey = storedKey();
    }
    assert.strictEqual(c.outboxSize, 1, "40 keyed calls coalesce to 1 outbox entry");
    const stored = JSON.parse(storage.map.get("restless.outbox") ?? "[]") as {
      coalesceKey?: string;
      args?: { title?: string };
      idempotencyKey?: string;
      sent?: boolean;
    }[];
    assert.strictEqual(stored.length, 1);
    assert.strictEqual(stored[0].coalesceKey, "move", "key persisted via storage adapter");
    assert.strictEqual(stored[0].args?.title, "move-39", "latest args kept");
    assert.strictEqual(stored[0].sent, false);
    assert.notStrictEqual(stored[0].idempotencyKey, firstKey, "idempotency key replaced");

    const results = await Promise.allSettled(promises);
    for (let i = 0; i < 39; i++) {
      assert.strictEqual(results[i].status, "rejected", `call ${i} rejected`);
      assert.strictEqual(
        (results[i] as PromiseRejectedResult).reason.code,
        "superseded",
        `call ${i} rejects with superseded`,
      );
    }
    assert.strictEqual(results[39].status, "fulfilled");
    assert.strictEqual(
      (results[39] as PromiseFulfilledResult<Task>).value.title,
      "move-39",
    );
    assert.strictEqual(state.creates, 1, "server ran exactly one action");
    assert.strictEqual(state.tasks.length, 1);
    assert.strictEqual(state.tasks[0].title, "move-39");
    assert.strictEqual(c.outboxSize, 0);
    assert.strictEqual(storage.map.get("restless.outbox"), undefined, "persisted outbox cleared after ack");
  } finally {
    c.close();
    await server.close();
  }
});

test("outbox coalesce: mixed keyed/unkeyed calls keep FIFO order (replacement keeps its slot)", async () => {
  const { server, state } = makeServer();
  const url = await start(server);
  const c = client(url, {
    // random: () => 1 → the reconnect delay is the full 100 ms cap,
    // so the client cannot reconnect mid-test while we queue calls.
    reconnect: { initialDelayMs: 100, maxDelayMs: 100, random: () => 1 },
  });
  try {
    await c.connect();
    c.disconnect();
    await new Promise((r) => setTimeout(r, 80));
    const pA = c.call("createTask", { title: "a" }, { coalesceKey: "k" });
    pA.catch(() => {});
    const pB = c.call("createTask", { title: "b" });
    const pC = c.call("createTask", { title: "c" }, { coalesceKey: "k" }); // replaces a, keeps its slot
    const pD = c.call("createTask", { title: "d" });
    assert.strictEqual(c.outboxSize, 3);
    const results = await Promise.allSettled([pA, pB, pC, pD]);
    assert.strictEqual(results[0].status, "rejected");
    assert.strictEqual((results[0] as PromiseRejectedResult).reason.code, "superseded");
    assert.strictEqual(results[1].status, "fulfilled");
    assert.strictEqual(results[2].status, "fulfilled");
    assert.strictEqual(results[3].status, "fulfilled");
    assert.deepStrictEqual(
      state.tasks.map((t) => t.title),
      ["c", "b", "d"],
      "replacement kept a's first slot; unkeyed calls unaffected",
    );
  } finally {
    c.close();
    await server.close();
  }
});

test("outbox coalesce: sent calls are never replaced", async () => {
  const { server, state } = makeServer();
  const url = await start(server);
  const c = client(url);
  try {
    await c.connect();
    const p1 = c.call<Task>("slowCreate", { title: "first" }, { coalesceKey: "slow" });
    await new Promise((r) => setTimeout(r, 20)); // frame already sent (send is sync)
    const p2 = c.call<Task>("slowCreate", { title: "second" }, { coalesceKey: "slow" });
    assert.strictEqual(c.outboxSize, 2, "sent call stays, new call queues separately");
    const [r1, r2] = await Promise.all([p1, p2]);
    assert.strictEqual(r1.title, "first");
    assert.strictEqual(r2.title, "second");
    assert.strictEqual(state.slowRuns, 2, "both actions ran server-side");
  } finally {
    c.close();
    await server.close();
  }
});

test("outbox coalesce: key persisted; restored entry coalesces in a new instance", async () => {
  const { server, state } = makeServer();
  const url = await start(server);
  const storage = memoryStorage();
  const first = client(url, { storage });
  const queued = first.call("createTask", { title: "old" }, { coalesceKey: "move" });
  queued.catch(() => { /* first client closes before ack */ });
  assert.strictEqual(first.outboxSize, 1);
  first.close(); // rejects queued, outbox stays persisted
  const stored = JSON.parse(storage.map.get("restless.outbox") ?? "[]") as {
    coalesceKey?: string;
    sent?: boolean;
  }[];
  assert.strictEqual(stored.length, 1);
  assert.strictEqual(stored[0].coalesceKey, "move");
  assert.strictEqual(stored[0].sent, false);

  const second = client(url, { storage, reconnect: { initialDelayMs: 50, maxDelayMs: 50 } });
  try {
    assert.strictEqual(second.outboxSize, 1, "restored from storage");
    // A new call with the same key replaces the restored entry (it
    // has no live promise to reject, so nothing rejects).
    const p = second.call<Task>("createTask", { title: "new" }, { coalesceKey: "move" });
    assert.strictEqual(second.outboxSize, 1);
    await second.connect();
    const created = await p;
    assert.strictEqual(created.title, "new");
    assert.strictEqual(state.creates, 1, "only the replacement ran");
    assert.strictEqual(state.tasks[0].title, "new");
  } finally {
    second.close();
    await server.close();
  }
});

test("reconnect jitter: injectable random controls the delay", async () => {
  const { server } = makeServer();
  const url = await start(server);
  // random() = 0 → delay 0 even with a 10 s base: reconnects at once.
  const fast = client(url, {
    reconnect: { initialDelayMs: 10000, maxDelayMs: 10000, random: () => 0 },
  });
  try {
    await fast.connect();
    fast.disconnect();
    await waitFor(() => fast.connected, "immediate reconnect with random()=0", 2000);
  } finally {
    fast.close();
  }

  // random() = 1 → full cap delay: no reconnect within 400 ms of a 2000 ms cap.
  const slow = client(url, {
    reconnect: { initialDelayMs: 2000, maxDelayMs: 2000, random: () => 1 },
  });
  try {
    await slow.connect();
    slow.disconnect();
    await new Promise((r) => setTimeout(r, 400));
    assert.strictEqual(slow.connected, false, "full-cap delay has not fired yet");
  } finally {
    slow.close();
    await server.close();
  }
});

test("reconnect online/offline: pauses while offline, reconnects immediately on online", async () => {
  const { server } = makeServer();
  const url = await start(server);
  // Stub browser network events: the client reads addEventListener
  // off globalThis at construction time. No navigator stub is
  // needed: the client's `offline` handler pauses reconnects
  // itself, and `online` clears the pause.
  const listeners = new Map<string, Set<() => void>>();
  const g = globalThis as unknown as {
    addEventListener?: unknown;
    removeEventListener?: unknown;
  };
  const origAdd = g.addEventListener;
  const origRemove = g.removeEventListener;
  g.addEventListener = (type: string, fn: () => void) => {
    if (!listeners.has(type)) listeners.set(type, new Set());
    listeners.get(type)!.add(fn);
  };
  g.removeEventListener = (type: string, fn: () => void) => {
    listeners.get(type)?.delete(fn);
  };
  const fire = (type: string): void => {
    for (const fn of [...(listeners.get(type) ?? [])]) fn();
  };
  const c = client(url, { reconnect: { initialDelayMs: 100, maxDelayMs: 100 } });
  try {
    await c.connect();
    // Go offline, then drop the socket: no reconnect while offline.
    fire("offline");
    c.disconnect();
    await new Promise((r) => setTimeout(r, 400));
    assert.strictEqual(c.connected, false, "no reconnect while offline");
    // Back online: reconnects immediately (attempts reset).
    fire("online");
    await waitFor(() => c.connected, "reconnect on online", 2000);
  } finally {
    c.close();
    assert.strictEqual(listeners.get("online")?.size ?? 0, 0, "online listener removed on close");
    assert.strictEqual(listeners.get("offline")?.size ?? 0, 0, "offline listener removed on close");
    g.addEventListener = origAdd;
    g.removeEventListener = origRemove;
    await server.close();
  }
});
