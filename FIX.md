# FIX.md: what still needs fixing in Restless

Checked 2026-12-20 against `main` @ `35514a7`. Sources: open issues #40 and #29,
`docs/SPEC-AUDIT.md`, and real-network tests (dead link, server restart, slow
link, attacks) run against the current build.

Each item lists: **problem → fix → new problems the fix causes (and how to handle them)
→ prompt** to paste into Claude Code inside this repo.

## Status at a glance

| # | Item | Severity | Status |
|---|------|----------|--------|
| 1 | Session takeover with only a sessionId | critical | **merged** (PR #44, `ff5e345`) |
| 2 | No heartbeat / dead-link detection | critical | **merged** (PR #51, superseding #46) |
| 3 | No frame-size limit, hello timeout, rate limit, session caps | security | **merged** (PR #54, superseding #52) |
| 4 | `authorize` never re-checked (#40.4) | security | **merged** (PR #59, superseding #57) |
| 5 | Handler error messages leak to clients (#40.9) | security | **merged** (PR #54, superseding #52) |
| 6 | App not told when its session is new | reliability | **merged** (PR #59, superseding #57) |
| 7 | Client advances `lastSeq` past dropped diffs (#40.6) | correctness | **merged** (PR #56, superseding #49) |
| 8 | Outbox flushes before replay is applied (#40.3) | correctness | **merged** (PR #59, superseding #57) (option (b)) |
| 9 | `bootSeq` catchup diff jumps the batch queue (#40.2) | correctness | **merged** (PR #56, superseding #49) |
| 10 | `Infinity` serialises as `null` in capabilities (#40.1) | bug | **merged** (PR #56, superseding #49) |
| 11 | Bootstrap duplicate ids / error without id (#40.8) | bug | **merged** (PR #56, superseding #49) |
| 12 | Piggyback flag ignored (#40.5) | spec | **merged** (PR #56, superseding #49) (blessed) |
| 13 | Outbox replays every stale action (no "latest wins") | network UX | **merged** (PR #55, superseding #50) |
| 14 | Reconnect backoff has no jitter; ignores `online` | network UX | **merged** (PR #55, superseding #50) |
| 15 | Sync compression blocks the event loop | scale | **merged** (PR #58, superseding #53) |
| 16 | Live query recomputed per subscriber | scale | **merged** (PR #58, superseding #53) |
| 17 | `welcome.rev` comment wrong (#40.10) | docs | **merged** (PR #56, superseding #49) |
| 18 | Not published to npm (#29) | release | owner step |

**Merge order (done):** #44 → #51 (heartbeat, superseding #46) → #54 → #55 → #56 → #58 → #59.
**Decision on PR #45 (hide docs): NOT merged — SPEC.md stays public.** Every item
above updates SPEC.md and the conformance vectors cite it, so hiding the docs would
have broken the spec-first workflow. PR #45 stays closed/unmerged. Conformance
vectors also cite SPEC.md.

---

## 1. Session takeover: PR #44
A `hello` with only `sessionId` resumed that session and replaced its user. Now a resume requires
`resumeToken` and the same user. **Status:** merged as PR #44 (`ff5e345`, 2026-12-20).

## 2. Heartbeat: PR #46 → merged as PR #51
Dead links (no FIN) were never noticed. Now the server sends ws pings and terminates dead
sockets, and the client pings after a silence and reconnects on timeout. **Status:** merged as PR #51 (`459cdb2`, 2026-12-20), superseding #46 (whose branch got a bad replay push and was closed unmerged; identical content on a clean branch).

---

## 3. Socket limits (frame size, hello timeout, rate limit, session caps)
**Problem (measured):**
- A 20 MB frame is accepted (ws default `maxPayload` is 100 MiB).
- A socket that never sends `hello` stays open indefinitely.
- 2000 actions in 110 ms from one client are all accepted.
- Unlimited sessions, each kept for 10 min with a 1000-frame buffer.

**Fix (server options):**
- `maxFrameBytes` (default 64 KiB → ws `maxPayload`).
- `helloTimeoutMs` (10 s, close 4408).
- `rateLimit {actionsPerSec:30, burst:60}`: a token bucket per session. Over the limit, send
  error `rate_limited`; the socket stays open.
- `maxSubscriptionsPerSession` (100) and `maxSessions` / `maxSessionsPerUser` (evict the oldest
  disconnected session first).

**New problems → fixes:**
- The outbox flush after a reconnect trips the rate limit → allow extra burst for 1 s after `welcome`,
  and the client treats `rate_limited` as retryable (keep the action in the outbox, back off).
- 4408 is a new close code → add it to the SPEC close-code table as *retryable*.

> **Prompt:** Harden the restless server's WebSocket path. Add options `maxFrameBytes` (default 65536, passed as ws `maxPayload`), `helloTimeoutMs` (default 10000 → close 4408 "hello timeout"), per-session token-bucket `rateLimit: { actionsPerSec: 30, burst: 60 }` with an extra burst allowance for 1s after welcome (over the limit → error frame `rate_limited` with the action id, socket stays open), `maxSubscriptionsPerSession` (100), and `maxSessions`/`maxSessionsPerUser`, which evict the oldest disconnected session. In the client, treat `rate_limited` as retryable: keep it in the outbox and retry with backoff. Treat 4408 as retryable. Add a test per option, plus a test that a 1000-action outbox flush completes without loss. Update SPEC.md's close/error code tables and conformance vectors.

## 4. `authorize` never re-checked (#40.4)
**Problem:** revoked access keeps receiving diffs for subscriptions that are already open,
across resume and every publish, for as long as the session lives.

**Fix:** re-run `authorize` on resume (cheap: once per subscription), and add
`server.revoke(userId | predicate)`. It re-checks matching subscriptions and sends
`error {code:"forbidden", id}` and then stops diffs.

**New problems → fixes:**
- Re-checking on every publish is too expensive → don't do it. Check on resume and on an explicit
  `revoke()`, and offer an opt-in `authorizeEvery: "publish"`.
- The client must drop the replica on a `forbidden` sub error → emit it to the subscriber and stop applying diffs.

> **Prompt:** In restless, re-run `authorize` for every surviving subscription when a session resumes (local or from stores); failures send an error frame `forbidden` with the subscription id and remove the subscription. Add `server.revoke(match)` (a userId or a predicate over ctx.user) that re-checks matching live subscriptions right away, and an opt-in `authorizeEvery: "publish"`. In the client, a `forbidden` error for a subscription clears its replica and reports it through the subscription and onError. Tests: revoke mid-stream stops diffs; resume after revocation gets forbidden; the default publish path does not call authorize. Update SPEC.md and docs/SPEC-AUDIT.md item 4.

**Done in PR #59:** implemented as specified. Decision (as recommended): no
re-check on every publish by default — resume + explicit `revoke()` +
opt-in `authorizeEvery: "publish"` only. A `revoke()` on a disconnected
session marks the subscription and the resume re-check reports it
(`forbidden`, then removal) when the client comes back.

## 5. Error message leakage (#40.9)
**Problem:** any non-`RestlessError` thrown by a handler sends its raw `message` to the client
(stack details, SQL, file paths).

**Fix:** unknown errors become `internal` / `"internal error"`, plus an `errorId`. The real error
goes to a new `onHandlerError(err, ctx, errorId)` hook. `RestlessError` messages still pass through.

**New problems → fixes:**
- Developers lose the message while debugging → `exposeErrors: true` option (dev only),
  and the debug/CLI tail shows the full error.

> **Prompt:** In restless server, stop sending raw messages of non-RestlessError throws (actions, live queries, authorize). Send `internal` with message "internal error" and a random `errorId`, and pass the original error to a new `onHandlerError(error, ctx, errorId)` option (default: console.error). RestlessError messages are unchanged. Add `exposeErrors` (default false) for development. Match the bridge's existing behaviour. Tests for action, query and authorize throws. Update SPEC.md error section and SPEC-AUDIT item 9.

## 6. Tell the app when its session is new
**Problem:** after a server restart or session expiry, `welcome.resumed:false` silently
re-subscribes. App state tied to the session (e.g. a game "join") is gone, and the app is never told.
Measured: `onStatus` only shows `connected→disconnected→connected`.

**Fix:**
- A client option `onSessionReset({previousSessionId,newSessionId})`. When it returns a
  Promise, the client awaits it (max 10 s) **before** flushing the outbox.
- `call(...,{bypassOutbox:true})` for calls made inside the hook.
- `onStatus` gains `connecting | resumed | reset`.

**New problems → fixes:**
- Anonymous idempotency is scoped by sessionId, so a reset loses the dedupe and a queued action
  could run twice → send a stable `clientId` in hello (kept in the storage adapter) and scope by it.
- A hook that never resolves would block the outbox → 10 s timeout, then report through onError.

> **Prompt:** In the restless client, add `onSessionReset({ previousSessionId, newSessionId })`, fired when a welcome has `resumed:false` after a previous session. Resubscribe first, await the hook (max 10s, then continue and report through onError), then flush the outbox. Add `call(..., { bypassOutbox: true })`. Widen `onStatus` to `connecting|connected|resumed|reset|disconnected`, backward compatible. Add a stable `clientId` (storage adapter) sent in hello, and have the server use it for the idempotency scope when there is no user id. Tests: server restart → hook fires once and queued actions flush after it; an anonymous action queued across a restart is applied exactly once; the first connect does not fire. Update SPEC.md.

**Done in PR #59:** implemented as specified. `onStatus` stays backward
compatible: `connected` still fires on every welcome, with `resumed` /
`reset` fired just before it on those welcomes, and `connecting` on each
socket attempt. While the reset hook / replay gate is pending, normal
calls queue in the outbox (only `bypassOutbox` sends); the send gate
re-opens before the flush.

## 7. `lastSeq` advances past dropped diffs (#40.6)
**Problem:** a diff for a subscription with no data yet is dropped, but `lastSeq` still moves forward,
so resume can never heal that replica.

**Fix:** when a diff can't be applied (unknown or no-data sub), re-subscribe that sub (the same
path applyPatch failure already uses), or don't advance `lastSeq` for it.

**New problems → fixes:** a re-subscribe storm when many subs diverge → debounce, so each sub
re-subscribes once per connection.

> **Prompt:** In the restless client, when a diff arrives for a subscription that exists but has no server data (or the patch fails), mark it `serverKnown=false` and re-subscribe it once per connection (debounced), the same path the applyPatch-failure branch uses. Never silently drop a diff while advancing lastSeq. Test: drop the first snapshot for one sub via a proxy → the replica converges. Update SPEC-AUDIT item 6.

## 8. Outbox flushes before replay is applied (#40.3)
**Problem:** on resume, the client resolves `connect()` and flushes queued actions on `welcome`,
before the replayed diffs arrive. Actions can run against a stale local view.

**Fix (pick and document one):**
- (a) Keep the current behaviour and say so clearly in SPEC.
- (b) Have the server mark the end of replay (`welcome.replayUntilSeq`). The client flushes and
  resolves `connect()` only after reaching it. Recommended.

**New problems → fixes:** a slightly slower first action after a resume → it's only the replay size;
measure it with `bench:lownet`.

> **Prompt:** In restless, add `replayUntilSeq` to a resumed welcome (the highest seq the server will replay; additive field). The client resolves connect() and flushes the outbox only after applying frames up to that seq (or immediately when absent, for old servers). Tests: actions queued offline are sent after replayed diffs are applied; old-server compatibility. Update SPEC.md resume section and SPEC-AUDIT item 3; add a conformance vector.

**Decision: option (b), done in PR #59.** `replayUntilSeq` is the highest
seq among the frames the server actually replays (withheld frames for
re-snapshotted / revoked subscriptions excluded), or the client's own
`lastSeq` when there is nothing to replay. The client also no longer
advances `lastSeq` to `welcome.seq` on a resumed welcome — it advances
only as frames are applied, so a socket lost mid-replay still resumes
the missing frames. Conformance vector `resume-replay-until-seq` pins it.

## 9. `bootSeq` catchup diff jumps the batch queue (#40.2)
**Fix:** enqueue the catchup diff into the session's batch queue like every other frame, so the
delivery order matches the seq order.
> **Prompt:** In restless server, route the subscribe-with-bootSeq catchup diff through the session batch queue instead of sending it immediately, so delivery order equals seq order. Add a test with batching on: queued frames for other subs arrive before the catchup diff. Update SPEC.md ordering exceptions and SPEC-AUDIT item 2.

## 10. `Infinity` → `null` in `welcome.capabilities` (#40.1)
**Fix:** omit the field (or send `0`, meaning disabled) when the value isn't finite. Clients already
treat a missing field as "off".
> **Prompt:** In restless server, when compressionThresholdBytes or bulkSnapshotRatio is Infinity, omit that field from welcome.capabilities (meaning disabled) instead of serialising null. Update the NegotiatedCapabilities type to optional, the client to treat a missing field as disabled, SPEC.md's capability table, and add a conformance vector.

## 11. Bootstrap duplicate ids / error without id (#40.8)
**Fix:** dedupe bootstrap subscriptions last-wins (the same as piggyback), and include the entry's `id` on
errors for malformed entries whenever it can be read.
> **Prompt:** Make restless HTTP bootstrap match piggyback: dedupe subscription ids last-wins, and include `id` on per-entry errors whenever the entry has a string id. Tests plus SPEC.md bootstrap section update.

## 12. Piggyback flag is advisory (#40.5)
**Decide:** either enforce it (ignore `hello.subscriptions` unless `capabilities.piggyback`) or bless
the current behaviour in SPEC. Recommended: bless it. It's harmless, and enforcing it would break
old clients.
> **Prompt:** Document in SPEC.md that hello.subscriptions is honoured regardless of capabilities.piggyback (the flag only signals client support), and close SPEC-AUDIT item 5.

## 13. Outbox "latest wins"
**Problem:** 40 offline `move` actions are replayed as a burst, though only the last one matters.

**Fix:** `call(name,args,{coalesceKey})`. A queued, unsent call with the same key is replaced
in place (keeps its position, gets a new idempotency key), and the old promise rejects with `superseded`.

**New problems → fixes:** callers awaiting the old promise see an error → use a distinct, documented
`superseded` code. The persisted outbox must store the key.
> **Prompt:** Add `coalesceKey` to RestlessClient.call()/doIt(): while a call is unsent in the outbox, a newer call with the same key replaces its args and idempotency key in place, and the old promise rejects with RestlessError("superseded"). Persist the key via the storage adapter. Tests: 40 offline keyed calls → 1 frame; mixed keyed/unkeyed calls keep order; sent calls are never replaced.

## 14. Jittered reconnect
**Problem:** backoff is 250 ms → 5 s with no jitter, so all clients hit a restarted node at once.

**Fix:** full jitter, `random(0, min(max, base·2ⁿ))`. In browsers, `online` → reconnect now; `offline` → pause.

**New problems → fixes:** tests that assume exact delays → an injectable `random` option.
> **Prompt:** Change the restless client reconnect to full jitter with an injectable `random` option; in browsers reconnect immediately on `online` (reset attempts) and pause on `offline`; remove listeners on close(). Update tests and SPEC.md reconnect section ("no jitter").

## 15. Non-blocking compression
**Problem:** `deflateSync` / `brotliCompressSync` run on the event loop for each large frame, per session.

**Fix:** use the async zlib APIs (threadpool), with sends chained per session to keep the seq
order, and compress identical payloads once.

**New problems → fixes:** threadpool saturation → keep the threshold, and send uncompressed when the queue is deep.
> **Prompt:** Replace deflateSync/brotliCompressSync in restless server and edge with async zlib, chaining sends per session so seq order is unchanged, and cache compressed bytes per identical payload. Add a bench measuring event-loop delay (perf_hooks.monitorEventLoopDelay) with 500 subscribers and 200 KB snapshots, before/after, and an ordering test.

## 16. Shared recompute
**Problem:** every publish re-runs the live query and diffs it once **per subscriber**, even with
identical args. That's O(subscribers × state).

**Fix:** a `{ shared: true }` query option: run the query once per (query, args) per pass and reuse the result for all subscribers;
subscribers with identical `lastSent` share one diff.

**New problems → fixes:** leaking per-user data → only share when explicitly marked; the default is unchanged.
> **Prompt:** Add `{ shared: true }` live queries to restless: one handler run per (query, canonical args) per publish pass, reused for all subscribers; subscribers with identical lastSent share one diff. Non-shared queries are unchanged. Tests: handler called once for 100 subscribers; per-user queries are never shared. Add a bench with 1000 subscribers.

## 17. `welcome.rev` comment (#40.10)
> **Prompt:** Fix the `welcome.rev` comment in packages/protocol/src/index.ts to say it is the max rev over piggybacked snapshots and diffs; close SPEC-AUDIT item 10.

## 18. Publish to npm (#29)
All prep is merged (#32). The remaining steps are owner-only:
1. Create the npm account and the `geltraxgt` org.
2. Create an automation token.
3. Add it as the `NPM_TOKEN` Actions secret.
4. `git tag v0.1.0 && git push origin v0.1.0`.

After that, consumers (Living Talk, PulseBoard) replace their vendored copies with
`@geltraxgt/restless-*`.

---

## After each fix
Run all of these, and they must stay green:
- `npm test`
- `npm run conformance`
- `npm run bench`, `npm run bench:lownet`

Wire-visible changes also need a conformance vector and a SPEC.md update. Tick the
matching item in issue #40 when it's done.
