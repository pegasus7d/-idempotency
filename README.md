# idempotency

HTTP middleware that makes `POST` endpoints safe to retry. A request carrying an
`Idempotency-Key` header runs its handler **at most once**; later retries with
the same key get a coherent, replayed response — no matter how they interleave.

In-memory, single node, standard library only.

## Install

```go
import "github.com/debayanbiswas/idempotency"
```

## Use

```go
store := idempotency.New(24 * time.Hour) // retain completed responses for 24h
stop := store.Start(time.Minute)         // background eviction of expired keys
defer stop()

mux := http.NewServeMux()
mux.Handle("/pay", store.Middleware(payHandler)) // wrap the mutating endpoint
```

Clients send a unique `Idempotency-Key` header per intended operation and retry
with the *same* key. Requests without the header pass straight through.

## Behavior

| Situation | Response |
|---|---|
| First request for a key | Handler runs; response stored |
| Retry after it completed (`< 500`) | Stored response replayed, `Idempotent-Replay: true` |
| Retry while the first is still running | `409 Conflict` (`Retry-After`) |
| Same key, different body or route | `422 Unprocessable Entity` |
| First execution returned `5xx` or panicked | Not stored — retry re-executes |
| Retry after the TTL window | Treated as a fresh request |

## Run the example

```sh
go run ./example
# in another terminal:
curl -s -XPOST localhost:8080/pay -H 'Idempotency-Key: abc' -d '{"amount":100}'
curl -s -XPOST localhost:8080/pay -H 'Idempotency-Key: abc' -d '{"amount":100}'
# same payment_id both times; the second carries Idempotent-Replay: true
```

## Test

```sh
go test -race ./...
```

## Design

See [DESIGN.md](DESIGN.md) for each decision and the alternative rejected for it.
