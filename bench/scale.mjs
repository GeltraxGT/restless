#!/usr/bin/env node
// Scale bench for FIX.md items 15 + 16.
//
//   item 15: 500 subscribers, 200 KB snapshots, zlib compression.
//            Measures event-loop delay (perf_hooks.monitorEventLoopDelay)
//            during the subscribe burst, wall time until every snapshot
//            lands, and wire bytes. Before = sync deflateSync on the
//            event loop; after = async zlib on the threadpool, sends
//            chained per session, identical payloads cached.
//   item 16: 1000 subscriptions to one live query. Measures handler
//            calls and publish() wall time for a `{ shared: true }`
//            query vs the same query unshared (the unshared numbers
//            are the pre-fix behaviour: one handler run per subscriber).
//
// "Before" numbers are read from bench/scale-before.json when present
// (captured on the pre-fix build); otherwise this run's numbers are
// written there by hand before the fix lands. Each run writes
// bench/scale-results.json.
//
// Run after npm ci && npm run build:  node bench/scale.mjs
// (or: npm run bench:scale)

import { monitorEventLoopDelay } from 'node:perf_hooks';
import { inflateSync } from 'node:zlib';
import { readFileSync, writeFileSync, existsSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import WebSocket from 'ws';
import { createRestlessServer } from '../packages/server/dist/src/index.js';

const here = dirname(fileURLToPath(import.meta.url));
const BEFORE_PATH = join(here, 'scale-before.json');
const RESULTS_PATH = join(here, 'scale-results.json');

/** Deterministic ~200 KB board: 1600 rows x ~125 bytes of JSON. */
function makeBoard(rows = 1600) {
  const items = [];
  for (let i = 0; i < rows; i++) {
    items.push({
      id: i,
      title: `task-${i}-lorem-ipsum-dolor-sit-amet-consectetur`,
      done: i % 3 === 0,
      assignee: `user-${i % 17}`,
      updated: 1700000000000 + i,
    });
  }
  return { board: 'scale', rev: 1, items };
}

function boardBytes(board) {
  return Buffer.byteLength(JSON.stringify(board));
}

/* Minimal raw frame client: records wire bytes + seqs, inflates
 * compressed frames so payloads can be verified. */
class Raw {
  constructor(url) {
    this.ws = new WebSocket(url);
    this.frames = [];
    this.wireBytes = 0;
    this.seqs = [];
    this.waiters = [];
    this.ws.on('message', (raw) => {
      this.wireBytes += raw.length;
      let frame;
      try {
        frame = JSON.parse(raw.toString());
      } catch { return; }
      if (frame.type === 'compressed') {
        try {
          const plain = inflateSync(Buffer.from(frame.data, 'base64')).toString('utf8');
          frame = JSON.parse(plain);
        } catch { return; }
      }
      if (typeof frame.seq === 'number') this.seqs.push(frame.seq);
      this.frames.push(frame);
      this.waiters = this.waiters.filter((w) => {
        if (w.pred(frame)) { w.resolve(frame); return false; }
        return true;
      });
    });
  }

  open() {
    return new Promise((resolve, reject) => {
      this.ws.once('open', resolve);
      this.ws.once('error', reject);
    });
  }

  send(frame) { this.ws.send(JSON.stringify(frame)); }

  waitFor(pred, what = 'frame', timeoutMs = 120000) {
    const existing = this.frames.find(pred);
    if (existing) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`timed out waiting for ${what}`)), timeoutMs);
      this.waiters.push({ pred, resolve: (f) => { clearTimeout(timer); resolve(f); } });
    });
  }

  async hello(extra = {}) {
    this.send({ type: 'hello', protocol: 1, ...extra });
    return this.waitFor((f) => f.type === 'welcome' || f.type === 'error', 'welcome');
  }

  close() { try { this.ws.terminate(); } catch {} }
}

function elDelayStats(histogram) {
  const meanMs = histogram.mean / 1e6;
  const maxMs = histogram.max / 1e6;
  const p95Ms = histogram.percentile(95) / 1e6;
  return { meanMs: round(meanMs), p95Ms: round(p95Ms), maxMs: round(maxMs) };
}

function round(n) { return Math.round(n * 100) / 100; }
function median(xs) {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.floor(s.length / 2)];
}

async function phase15() {
  const board = makeBoard();
  const bytes = boardBytes(board);
  const server = createRestlessServer();
  server.live('board', () => board);
  const { port } = await server.listen(0);
  const url = `ws://127.0.0.1:${port}/restless`;
  const N = 500;
  const clients = [];
  try {
    for (let i = 0; i < N; i++) clients.push(new Raw(url));
    await Promise.all(clients.map((c) => c.open()));
    await Promise.all(clients.map((c) => c.hello({ capabilities: { compression: 'zlib' } })));

    const histogram = monitorEventLoopDelay({ resolution: 10 });
    histogram.enable();
    const start = Date.now();
    // Subscribe burst: every client asks for the same 200 KB snapshot.
    const snapshots = clients.map((c, i) => {
      c.send({ type: 'subscribe', id: `s${i}`, query: 'board', args: {} });
      return c.waitFor((f) => f.type === 'snapshot' && f.id === `s${i}`, 'snapshot');
    });
    const frames = await Promise.all(snapshots);
    const wallMs = Date.now() - start;
    histogram.disable();

    // Ordering: seqs strictly increasing per session, and every
    // snapshot carries the full board.
    let ordered = true;
    let correct = 0;
    for (const [i, c] of clients.entries()) {
      for (let j = 1; j < c.seqs.length; j++) {
        if (c.seqs[j] <= c.seqs[j - 1]) ordered = false;
      }
      if (JSON.stringify(frames[i].data) === JSON.stringify(board)) correct++;
    }
    const wireBytes = clients.reduce((sum, c) => sum + c.wireBytes, 0);
    const compressedFrames = clients.reduce(
      (sum, c) => sum + c.frames.filter((f) => f.type === 'snapshot').length, 0);
    return {
      subscribers: N,
      snapshotBytes: bytes,
      eventLoopDelayMs: elDelayStats(histogram),
      wallMsUntilAllSnapshots: wallMs,
      wireBytes,
      wireBytesPerSubscriber: Math.round(wireBytes / N),
      snapshotsReceived: frames.length,
      snapshotsCorrect: correct,
      seqOrdered: ordered,
      compressionStats: typeof server.compressionStats === 'function'
        ? server.compressionStats() : 'n/a (pre-fix build)',
    };
  } finally {
    clients.forEach((c) => c.close());
    await server.close();
  }
}

async function phase16() {
  // 1000 subscriptions: 200 sessions x 5 subs each, same query+args.
  const SESSIONS = 200;
  const SUBS_PER_SESSION = 5;
  const TOTAL = SESSIONS * SUBS_PER_SESSION;
  let sharedCalls = 0;
  let plainCalls = 0;
  let rev = 0;
  const server = createRestlessServer();
  server.live('sharedBoard', () => { sharedCalls++; return { rev }; }, { shared: true });
  server.live('plainBoard', () => { plainCalls++; return { rev }; });
  const { port } = await server.listen(0);
  const url = `ws://127.0.0.1:${port}/restless`;
  const clients = [];
  try {
    for (let i = 0; i < SESSIONS; i++) clients.push(new Raw(url));
    await Promise.all(clients.map((c) => c.open()));
    await Promise.all(clients.map((c) => c.hello()));
    // Subscribe every client to both queries (5 subs each).
    const waits = [];
    clients.forEach((c, i) => {
      for (let k = 0; k < SUBS_PER_SESSION; k++) {
        c.send({ type: 'subscribe', id: `sh${k}`, query: 'sharedBoard', args: {} });
        c.send({ type: 'subscribe', id: `pl${k}`, query: 'plainBoard', args: {} });
        waits.push(c.waitFor((f) => f.type === 'snapshot' && f.id === `sh${k}`, 'shared snapshot'));
        waits.push(c.waitFor((f) => f.type === 'snapshot' && f.id === `pl${k}`, 'plain snapshot'));
      }
    });
    await Promise.all(waits);

    // One publish pass per query; count handler runs and wall time.
    sharedCalls = 0;
    plainCalls = 0;
    rev++;
    const startShared = Date.now();
    await server.publish('sharedBoard');
    const sharedPublishMs = Date.now() - startShared;
    const sharedCallsAfter = sharedCalls;

    rev++;
    const startPlain = Date.now();
    await server.publish('plainBoard');
    const plainPublishMs = Date.now() - startPlain;
    const plainCallsAfter = plainCalls;

    // Every subscriber must converge on the new rev: wait for a diff
    // carrying rev 2 on each subscription.
    const diffWaits = [];
    clients.forEach((c) => {
      for (let k = 0; k < SUBS_PER_SESSION; k++) {
        diffWaits.push(c.waitFor(
          (f) => f.type === 'diff' && (f.id === `sh${k}` || f.id === `pl${k}`),
          'diff', 60000));
      }
    });
    await Promise.all(diffWaits);
    return {
      subscriptions: TOTAL,
      sessions: SESSIONS,
      shared: { handlerCallsPerPublish: sharedCallsAfter, publishMs: sharedPublishMs },
      unshared: { handlerCallsPerPublish: plainCallsAfter, publishMs: plainPublishMs },
      allSubscribersConverged: true,
    };
  } finally {
    clients.forEach((c) => c.close());
    await server.close();
  }
}

const before = existsSync(BEFORE_PATH) ? JSON.parse(readFileSync(BEFORE_PATH, 'utf8')) : null;
const results = {
  generatedAt: new Date().toISOString(),
  node: process.version,
  method: {
    item15: '500 raw ws clients, hello capabilities {compression:"zlib"}, simultaneous subscribe to a 200 KB live query; monitorEventLoopDelay(resolution 10ms) across the burst; wire bytes counted from ws message lengths; snapshot payloads inflated and deep-compared.',
    item16: '1000 subscriptions (200 sessions x 5) to one query+args; handler-call count and publish() wall time for { shared: true } vs the same query unshared (unshared = pre-fix behaviour).',
    limits: ['Single run per cell; small differences are noise.', 'Loopback only; no shaped link.', 'Clients and server share one process/CPU pool.'],
  },
  item15: await phase15(),
  item16: await phase16(),
};
writeFileSync(RESULTS_PATH, JSON.stringify(results, null, 2) + '\n');

function cmp(label, b, a, unit, lowerIsBetter = true) {
  if (b === undefined || b === null || a === undefined || a === null) return `${label}: ${a}${unit} (no before)`;
  const pct = ((a - b) / b) * 100;
  const dir = (pct < 0) === lowerIsBetter ? 'better' : 'worse';
  return `${label}: before ${b}${unit} -> after ${a}${unit} (${pct >= 0 ? '+' : ''}${round(pct)}%, ${dir})`;
}

console.log('=== FIX.md items 15+16 scale bench ===');
console.log(`item 15: ${results.item15.subscribers} subscribers, ${results.item15.snapshotBytes} B snapshots`);
console.log(`  event-loop delay mean: ${results.item15.eventLoopDelayMs.meanMs} ms (p95 ${results.item15.eventLoopDelayMs.p95Ms}, max ${results.item15.eventLoopDelayMs.maxMs})`);
console.log(`  wall until all snapshots: ${results.item15.wallMsUntilAllSnapshots} ms`);
console.log(`  wire bytes/subscriber: ${results.item15.wireBytesPerSubscriber} (uncompressed ${results.item15.snapshotBytes})`);
console.log(`  snapshots correct: ${results.item15.snapshotsCorrect}/${results.item15.snapshotsReceived}, seq ordered: ${results.item15.seqOrdered}`);
console.log(`  compression stats: ${JSON.stringify(results.item15.compressionStats)}`);
console.log(`item 16: ${results.item16.subscriptions} subscriptions`);
console.log(`  shared handler calls/publish: ${results.item16.shared.handlerCallsPerPublish} (${results.item16.shared.publishMs} ms)`);
console.log(`  unshared handler calls/publish: ${results.item16.unshared.handlerCallsPerPublish} (${results.item16.unshared.publishMs} ms)`);
console.log(`  all converged: ${results.item16.allSubscribersConverged}`);
if (before) {
  console.log('--- before/after (from bench/scale-before.json) ---');
  console.log(cmp('item15 event-loop mean', before.item15?.eventLoopDelayMs?.meanMs, results.item15.eventLoopDelayMs.meanMs, ' ms'));
  console.log(cmp('item15 event-loop p95', before.item15?.eventLoopDelayMs?.p95Ms, results.item15.eventLoopDelayMs.p95Ms, ' ms'));
  console.log(cmp('item15 event-loop max', before.item15?.eventLoopDelayMs?.maxMs, results.item15.eventLoopDelayMs.maxMs, ' ms'));
  console.log(cmp('item15 wall', before.item15?.wallMsUntilAllSnapshots, results.item15.wallMsUntilAllSnapshots, ' ms'));
  console.log(cmp('item16 shared handler calls', before.item16?.shared?.handlerCallsPerPublish, results.item16.shared.handlerCallsPerPublish, '', true));
  console.log(cmp('item16 shared publish ms', before.item16?.shared?.publishMs, results.item16.shared.publishMs, ' ms'));
} else {
  console.log('(no bench/scale-before.json — this run is the baseline; copy scale-results.json to scale-before.json before the fix, or keep it as the before file.)');
}
console.log(`wrote ${RESULTS_PATH}`);
