# SPEC audit — issue #34 (Worker A)

Audited `SPEC.md` against the actual wire behaviour in
`packages/protocol`, `packages/server`, and `packages/client` at
`main` `57309f7`, using the stranger-implements-a-client test:
could someone implement a compatible client (or server) from
`SPEC.md` alone? Edge/Blob/Bridge got cheap spec notes only, per
scope. No code was changed and no wire behaviour was altered —
every fix below documents what the code already does.

## Behaviour that was only in code, now fixed in SPEC.md

1. **Resume wire order was documented backwards.** SPEC said the
   server replays missed frames, *then* answers `welcome`. The
   code sends `welcome` first (with piggyback snapshots/diffs
   inside, `welcome.seq` = session maximum) and replays after
   it, withholding snapshot/diff frames for re-snapshotted
   subscriptions. Also now documented: the exact resume-success
   condition (`oldestBufferedSeq - 1 <= lastSeq <= sessionSeq`,
   `lastSeq` required), fresh-session fallbacks, surviving
   subscriptions not listed in the piggyback, 4409 takeover,
   auth re-running on resume, and `authorize` re-running on resume
   (FIX.md item 4: per surviving subscription, with a `forbidden`
   error and removal on failure; `revoke()`; opt-in
   `authorizeEvery: "publish"` — the default publish path still
   never re-runs it), plus `welcome.replayUntilSeq` (FIX.md item
   8: the highest seq actually replayed, which the reference
   client waits for before resolving `connect()` and flushing its
   outbox) and the rule that a resumed welcome does not advance
   `lastSeq` to `welcome.seq`.
2. **`seq` mechanics.** Fresh `welcome.seq` is 0; welcome/batch/
   compressed copy an inner seq and consume none; error/pong
   consume none; delivered seqs are strictly increasing but not
   contiguous; only logical snapshot/diff/ack frames enter the
   1000-frame (not byte) resume ring, including frames produced
   while disconnected.
3. **Field tables with required/optional** for every client and
   server frame, including presence rules that were previously
   guesswork: `resumeToken` only on extended hellos,
   `capabilities` iff the hello carried one, `snapshots` iff it
   carried `subscriptions` (possibly `[]`), `diffs`/
   `subscriptionErrors` only when non-empty, `welcome.rev` only
   for negotiated sessions with snapshots/diffs (and it is the
   max over snapshots *and* diffs — the protocol package comment
   says snapshots only), `edgeSnapshotUrl` even for plain hellos.
4. **Validation exactness.** Unknown fields ignored; unknown
   client frame types get `bad_request` (socket stays open);
   frames before hello / duplicate hello get `bad_request` and
   the connection survives; `args` is any JSON value, defaults
   to `{}`; handler `undefined` becomes `null`; ids/names may
   be empty strings; only `idempotencyKey` must be non-empty;
   `lastSeq` may be fractional/negative; `hello.protocol` must
   be the number `1` (`"1"` is `bad_request`, not `version`).
5. **Capability negotiation table**, including: piggybacked
   subscriptions are processed whether or not
   `capabilities.piggyback` is true (the flag is advisory only —
   blessed as intentional, FIX.md item 12); `compression: true` is
   accepted as well as `"zlib"`; batch window clamping; the five
   always-present negotiated fields plus `compressionThresholdBytes`
   / `bulkSnapshotRatio`, present only when the feature is enabled
   and absent (never `null`) when disabled (FIX.md item 10);
   `rev` only on negotiated sessions (the counter still advances
   for everyone).
6. **Connection state machine + close-code table** (4406/4401/
   4400/4409/1013/1001/1000 with reasons), client fatal-vs-retry
   rule, reconnect backoff (250 ms → 5 s, no jitter), no hello
   timeout/heartbeat/frame-size limit, exact upgrade pathname,
   no subprotocol/permessage-deflate, per-connection client
   frames handled strictly in arrival order.
7. **Ordering guarantees**, including diffs-before-ack (SPEC
   previously said not to assume ack last), batch queue-position
   coalescing, errors flushing the batch queue, and the two
   seq-order exceptions (welcome-before-replay, plus pong
   overtaking batches) — a `bootSeq` catchup diff no longer
   overtakes the queue: it goes through the session batch queue
   like any other data frame (FIX.md item 9).
8. **Patch format exactness**: intermediate path segments must
   exist, `set` at `index === length` appends, root delete is
   invalid, splice `deleteCount` clamps, numeric segment into an
   object coerces, empty patch only for already-current
   `bootSeq` catchup, and the differ's generation rules
   (prefix/suffix trim, same-length elementwise, single splice,
   object delete-then-set order). Diverged-replica recovery
   (re-subscribe) is now stated, including the no-snapshot-yet
   case: a diff for a known subscription with no server data
   re-subscribes it once per connection (FIX.md item 7).
9. **Idempotency scope and lifecycle**: scope is
   `(user.id ?? user.sub ?? sessionId, action name, key)`, args
   not included, in-flight duplicates wait, failures not
   cached, `authorize` runs before dedupe, duplicate ack gets a
   new seq and still triggers a publish pass, FIFO eviction at
   1000 with no TTL, shared-store TTL/pending/conflict numbers.
10. **Auth/authorize exactness**: no-auth mode, `false`/`null`/
    `undefined`/throw rejection vs `0`/`""` accepted, ctx
    session ids per entry point (`bootstrap`/`edge`/`debug`/
    `programmatic`), authorize throw mapping, and where
    authorize does/doesn't run. Live-query failure during
    recomputation sends nothing; at subscribe time it errors
    and leaves a previous same-id subscription untouched.
11. **Backpressure numbers**: strict-greater thresholds
    (1 MiB coalesce, 16 MiB close 1013), 10 ms poll,
    `coalesceMaxMs` force-send, snapshots/acks/errors/pongs not
    backpressure-checked, pending diff replayed at next hello.
12. **Client outbox semantics**: always-outbox-first, FIFO
    re-send with same ids/keys on every reconnect, removal only
    on ack/error, persisted shape/key, restored-entry ack/error
    handling, no call timeout, `close()` behaviour. Optimistic
    overlay mechanics (authoritative state underneath, compose
    order, emit suppression) likewise.
13. **HTTP bootstrap wire**: exact path/methods/statuses, 64 KiB
    cap, Bearer-over-body precedence, duplicate ids deduped
    last-wins (same as piggyback), malformed entry error carrying
    the entry's `id` whenever it has a string id (FIX.md item 11),
    `bootSeq` ignored, per-snapshot
    rev, error shape, CORS/Vary/no-store headers, br/gzip
    negotiation with q-values and 406, and that HTTP br/gzip is
    unrelated to the WebSocket zlib `compressed` frame (whose
    threshold/size comparison/base64 details are now pinned).
14. **Limits/defaults table** for every wire-relevant server
    option, plus the absence of subscribe-count/rate/frame-size
    limits.
15. **Debug endpoint wire** (routes, shapes, token headers,
    auth bypass, frame-log redaction/format) — previously one
    sentence.
16. **Versioning correction**: no range negotiation; new
    server→client frame types are ignorable by the reference
    client, new client→server types are not (server replies
    `bad_request`).

## Cheap notes added for Edge / Blob / Bridge

- Edge: `{hash, chunk, signature}` envelope, snapshot/diff chunk
  fields, canonical JSON definition, GET/HEAD only, mount
  prefixes, per-encoding ETags, br/gzip/identity negotiation +
  406, flat `{error: "<code>", message}` error shape.
- Blob: full route table with statuses, upload-status and
  complete-result shapes, chunk offset semantics, Range/206/
  416/304 behaviour, flat error shape and code→status map.
- Bridge: `{data}` query/action shapes, query-param args
  fallback, webhook `{ok, deduped, data}` + replay header +
  `{raw}` non-JSON bodies, `/healthz`, `/docs.json` alias,
  `x-api-key` scopes, `x-session-id`, `x-request-id`, 429 +
  `Retry-After`, body cap.

## Remaining findings (not fully spec'd — follow-up candidates)

- **Multi-node internals** are only pointed at
  (`docs/multi-node.md`): the pub/sub notice format
  (`{v:1, origin, query?, args?}`), the stored-session record
  shape, and Redis key layout are wire-adjacent (another
  implementation sharing the stores would need them) but are
  not in SPEC.md. Token-only resume not consulting the shared
  session store is noted in the Resume section.
- **CLI frame-log/replay format** is mentioned via the debug
  endpoint; the `--log` JSONL redaction is the same shape, but
  `inspect`/`replay` acceptance rules are not spec'd.
- **Bridge OpenAPI generation** output shape and
  `importOpenAPI` mapping semantics remain README/code-only;
  only the served routes are noted.
- **Edge diff chunks** (`publishDiff`) have no client-side
  consumer in the reference client (boot uses snapshot chunks
  only); the chunk shape is noted but no apply/chain rules are
  spec'd.
- **Blob upload expiry/GC**: none exists in code (uploads
  persist until complete/abort); not stated in SPEC.
- React binding (`useLive`) semantics are client-library API,
  not wire; out of scope here.

## Clear bugs / hazards found (noted, NOT fixed — no code changes in this PR)

1. **Negotiated capabilities can serialize `null` numbers.**
   With `compressionThresholdBytes: Infinity` (the documented
   way to disable compression) or `bulkSnapshotRatio: Infinity`,
   `welcome.capabilities` contains
   `"compressionThresholdBytes": null` / `"bulkSnapshotRatio":
   null`, violating the `NegotiatedCapabilities` type and the
   field table. Suggest clamping/omitting or echoing a sentinel.
   **Fixed (FIX.md item 10):** the server omits a non-finite
   threshold/ratio field instead of serialising `null`; the
   type marks both optional, SPEC.md says absent means disabled,
   and a conformance vector pins it.
2. **`bootSeq` catchup diff bypasses the batch queue.** On a
   batching session, a subscribe-with-`bootSeq` diff is sent
   immediately, overtaking earlier queued snapshot/ack/diff
   frames. Seq order is preserved numerically but delivery
   order is not; a client applying in delivery order (as spec'd)
   sees the catchup before older queued frames for other
   subscriptions. Harmless for the same subscription (its base
   is the boot snapshot), surprising in general. `pong`
   similarly overtakes queued batches (harmless, no seq).
   **Fixed (FIX.md item 9):** the catchup diff now goes through
   the session batch queue like every other data frame; SPEC.md
   no longer lists it as an ordering exception.
3. **Reference client resolves `connect()` and flushes its
   outbox on `welcome`, before replay is applied.** Queued
   actions can execute before the client has applied replayed
   diffs, and `connect()` resolution does not mean "caught up".
   Documented in SPEC; worth an explicit decision on whether
   that's the intended contract.
   **Decided and fixed (FIX.md item 8, option (b)):** the server
   sends `replayUntilSeq` on resumed welcomes (highest seq
   actually replayed; the client's own `lastSeq` when there is
   nothing to replay) and the reference client resolves
   `connect()` and flushes the outbox only after applying frames
   up to that seq — immediately when the field is absent (old
   servers). A resumed welcome also no longer advances `lastSeq`
   to `welcome.seq`. Conformance vector
   `resume-replay-until-seq` pins it.
4. **`authorize` is never re-checked** for surviving
   subscriptions (resume, recomputation, publish). Revoked
   access keeps receiving diffs until unsubscribe/disconnect
   past the session TTL. Documented; may be intended
   (performance), but it is a security-relevant semantic that
   deserves an explicit owner decision.
   **Decided and fixed (FIX.md item 4):** `authorize` is re-run
   for every surviving subscription on resume (local or from
   stores), failures send error `forbidden` with the
   subscription id and remove the subscription; `server.revoke
   (userId | predicate)` re-checks matching live subscriptions
   right away (disconnected sessions are marked and reported on
   resume); opt-in `authorizeEvery: "publish"` re-runs it on
   every publish pass. The default publish path deliberately
   does **not** re-check (too expensive). The reference client
   clears the replica on a `forbidden` subscription error.
5. **Piggyback capability flag is advisory only** — the server
   establishes `hello.subscriptions` even when
   `capabilities.piggyback` is false/absent. Documented as-is;
   either enforce or bless.
   **Blessed (FIX.md item 12):** the current behaviour is
   intentional — the flag only signals client support, and
   enforcing it would break old clients. SPEC.md says so in the
   capability table and the Cold-start section.
6. **Client drops diffs for unknown/no-data subscriptions but
   still advances `lastSeq`**, so a diverged replica cannot
   recover via resume (the gap is recorded as applied); only a
   fresh subscribe heals it. The applyPatch-failure path does
   re-subscribe; the no-server-data path does not.
7. **No hello timeout or max frame size** in the reference server
   (`ws` defaults only) — a slow-loris / oversized-frame exposure
   worth a deliberate limit.
   *Update (FIX.md items 2–3):* hello timeout (`helloTimeoutMs`,
   default 10 s → close 4408) and max frame size (`maxFrameBytes`,
   default 64 KiB → close 1009) are now implemented, with a
   per-session action rate limit and session/subscription caps;
   see SPEC.md "Limits and defaults". The heartbeat half of this
   item is fixed in PR #51; see SPEC.md "Liveness".
8. **Bootstrap duplicate subscription ids** each produce a
   snapshot (piggyback dedupes last-wins); a malformed
   bootstrap entry's error has no `id`, so clients cannot
   correlate it. Inconsistent with piggyback semantics.
   **Fixed (FIX.md item 11):** bootstrap now dedupes ids
   last-wins like piggyback, and a malformed entry's error
   carries the entry's `id` whenever it has a string id.
9. **Error message leakage**: non-`RestlessError` handler throws
   carry their `message` to the wire as `internal` (and
   authorize throws as `forbidden`). The bridge deliberately
   genericises unknown errors; the core protocol does not.
   *Fixed (FIX.md item 5):* unknown throws now reach the wire
   only as `internal` / `"internal error"` (authorize throws as
   `forbidden` / `"not allowed"`), each with a random `errorId`;
   the original goes to the new `onHandlerError(error, ctx,
   errorId)` hook (default `console.error`). `RestlessError`
   messages pass through unchanged. Dev-only `exposeErrors: true`
   restores the original message on the wire. The core protocol
   now matches the bridge. See SPEC.md "Error codes".
10. **`welcome.rev` protocol comment** in
    `packages/protocol/src/index.ts` says "highest rev among
    snapshots"; the code includes diffs. Comment-only fix for a
    code PR (out of scope here: SPEC.md + this file only).
    **Fixed (FIX.md item 17):** the comment now says it is the
    max rev over piggybacked snapshots and diffs.

## Unclear / owner calls

- Whether findings 2–5 above are intended contract or bugs to
  fix in code (each would be a wire-visible change, so none was
  made silently here).
- Whether multi-node store/pubsub formats should be promoted
  into SPEC.md as a versioned internal wire, or stay
  implementation detail behind `docs/multi-node.md`.

## Fixed (FIX.md item 7)

Finding 6 above (no-server-data path): it now uses the same
recovery as the applyPatch-failure path — mark the subscription
not-server-known and re-subscribe it, debounced to once per
connection. Unknown ids are still dropped (with `lastSeq`
advancing, as SPEC.md states).
