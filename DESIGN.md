# DESIGN.md — Idempotency-Key Middleware

## The model

Every idempotency key maps to a `record` with a state. One atomic step under a
single mutex — `check` — reads the current record and decides what to do:

```
key → [running] → [completed]   (response stored, replayed to later retries)
          └── on 5xx / panic: record deleted → next retry re-executes
```

`check` is the only place a key transitions nil→running, and it also classifies
an existing record (mismatch / in-flight / replay) — all under the lock, so no
state field is ever read mid-transition. The handler runs *outside* the lock;
the running record itself is the per-key lock for the duration of execution.

## Decisions (and the alternative rejected for each)

### 1. Retry while the first execution is still in flight → `409 Conflict`
The second request sees a `running` record and is rejected immediately with
`Retry-After`. The caller already has retry logic — that's why it sent a key.
**Rejected:** blocking the second request until the first finishes. Needs a
per-key done-channel/cond-var, a timeout policy, and holds a connection open
doing nothing; strictly more machinery for no stronger guarantee.

### 2. Same key, different request → `422 Unprocessable Entity`
Each record stores a SHA-256 fingerprint of `method + path + body`. A retry
whose fingerprint doesn't match is a client bug: the key no longer identifies
one operation. We refuse rather than answer the wrong question.
**Rejected:** executing it as a fresh request — silently breaks the
exactly-once contract and hides the client bug. We store the hash, not the
body, so per-key memory stays O(1).

### 3. First execution failed → split by fault
- **< 500 (success or 4xx):** deterministic outcome of the request itself.
  Stored and replayed — retrying an identical bad request yields the identical
  error.
- **5xx / handler panic:** the record is **deleted**; the next retry genuinely
  re-executes. A transient server fault is exactly what the client is retrying
  to get past.
**Rejected:** Stripe's "replay everything, even 500s." Stripe's records are
durable, so their 500-replay is about crash consistency; in-memory, replaying
a transient failure until TTL just pins the client to the failure.

### 4. Bounded memory → TTL per record + janitor goroutine
Completed records expire after a configurable TTL. Expiry is enforced two ways:
lazily in `check` (an expired completed record is treated as absent, so its key
re-executes and the entry is replaced) and eagerly by a background janitor
(`Start`) that sweeps expired records so keys that are *never* retried don't
accumulate. Running records are never evicted regardless of age. The guarantee
is therefore explicitly *time-bounded*: retries within the TTL window are safe.
**Rejected:** LRU with a size cap. LRU evicts by memory pressure, so under load
it can evict a key whose legitimate retry is seconds away — the guarantee
silently disappears exactly when traffic is high. TTL matches the actual
contract ("how late can a retry plausibly arrive").

### 5. No `Idempotency-Key` header → pass straight through
The header is the client opting in. Without it the middleware does nothing, so
it can wrap mixed routers safely.
**Rejected:** rejecting keyless requests with 400 — stricter, but makes the
middleware non-composable and breaks every caller that never opted in.

### 6. Concurrency → one mutex, and the *decision* is under it too
All map mutations and every read of a record's `state` happen inside a single
`sync.Mutex`. `check` returns an `outcome` (execute / in-flight / mismatch /
replay) decided under the lock; the middleware only acts on that value. The
critical section is O(1) and the handler runs outside it. Verified with
`go test -race -count=10` and a 50-goroutine hammer test asserting the handler
runs exactly once.
**Rejected:** deciding on `rec.state` *after* `check` returns (an earlier
version did this) — it races with `finish` writing the state, which `-race`
caught. Also rejected (for now): sharded locks — unnecessary until the single
mutex is a measured bottleneck. The one field read outside the lock is a
*completed* record's stored response in `replay`; that is safe because a
completed record is terminal and never mutated again.

### Panic safety
The handler is wrapped in a `recover`. On panic: the record is deleted (so the
key is not a permanent running tombstone) and a 500 is returned. Without this,
one panic makes the operation un-retryable until TTL expiry.

## Out of scope — and what changes when it isn't

Single node, in-memory. A crash wipes the map and the process together, so
stale running records from dead processes cannot exist. At multi-node, three
things change: the map becomes a shared store (Redis `SET NX` / Postgres
`INSERT ... ON CONFLICT`), running must carry a lease/expiry because the record
and the process can now die independently, and you need recovery points because
"crashed after the side effect, before recording completed" becomes observable.
Also out of scope: streaming/large response bodies (responses are buffered for
replay) and replaying hop-by-hop headers.
