// Package idempotency provides HTTP middleware that makes POST endpoints safe
// to retry. A request carrying an Idempotency-Key header runs its handler at
// most once; later retries with the same key get a coherent, replayed response.
//
// In-memory, single node. See vectorshift-DESIGN.md for the decisions.
package idempotency

import (
	"bytes"
	"crypto/sha256"
	"io"
	"net/http"
	"sync"
	"time"
)

// state is the lifecycle of one key's record.
type state int

const (
	running   state = iota // handler is executing; no response stored yet
	completed              // handler finished; response is stored for replay
)

// record is everything we remember about one idempotency key.
type record struct {
	state       state
	fingerprint [32]byte // SHA-256 of method+path+body; detects key reuse
	status      int      // stored response, filled in once completed
	header      http.Header
	body        []byte
	expiresAt   time.Time // when a completed record may be evicted
}

// Store holds all records and guards them with a single mutex.
type Store struct {
	mu   sync.Mutex
	recs map[string]*record
	ttl  time.Duration
	now  func() time.Time // injectable clock so TTL is testable without sleeping
}

// New returns a Store whose completed records are retained for ttl before they
// become eligible for eviction. It uses the real wall clock.
func New(ttl time.Duration) *Store {
	return &Store{
		recs: make(map[string]*record),
		ttl:  ttl,
		now:  time.Now,
	}
}

// headerKey is the request header carrying the client-supplied idempotency key.
const headerKey = "Idempotency-Key"

// Middleware wraps next so that requests carrying an Idempotency-Key header run
// next at most once. A request with no key is passed straight through with no
// idempotency guarantee, so the middleware can safely wrap mixed routers.
func (s *Store) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get(headerKey)
		if key == "" {
			next.ServeHTTP(w, r)
			return
		}

		fp, err := fingerprint(r)
		if err != nil {
			http.Error(w, "cannot read request body", http.StatusBadRequest)
			return
		}

		rec, out := s.check(key, fp)
		switch out {
		case outcomeMismatch:
			// Same key, different request (body or route). The key no longer
			// identifies one operation, so we refuse rather than answer the
			// wrong question.
			http.Error(w, "idempotency key reused for a different request", http.StatusUnprocessableEntity)
			return
		case outcomeInFlight:
			// A first execution is still in flight for this key. The client
			// already retries (that's why it sent a key), so reject fast rather
			// than block a goroutine waiting for it to finish.
			w.Header().Set("Retry-After", "1")
			http.Error(w, "request with this key is already in progress", http.StatusConflict)
			return
		case outcomeReplay:
			// Completed record is terminal and never mutated again, so reading
			// its stored response here without the lock is safe.
			replay(w, rec)
			return
		}

		// outcomeExecute: first time for this key: run the handler and store it.
		cw := &capture{ResponseWriter: w}
		panicked := true // set to false only if the handler returns normally
		func() {
			defer func() {
				if p := recover(); p != nil {
					// The handler panicked before finishing. Drop the record so
					// the key is not a permanent running tombstone, then fail
					// this request. A retry will re-execute from scratch.
					s.remove(key)
					if !cw.wroteHeader {
						cw.WriteHeader(http.StatusInternalServerError)
					}
				}
			}()
			next.ServeHTTP(cw, r)
			panicked = false
		}()
		if panicked {
			return
		}
		s.finish(key, rec, cw)
	})
}

// remove deletes a key's record under the lock. Used when an execution leaves
// nothing worth remembering (panic).
func (s *Store) remove(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.recs, key)
}

// Start launches a background janitor that sweeps expired completed records
// every interval, so keys that are never retried do not accumulate forever
// (lazy expiry only frees a key when it is looked up again). It returns a stop
// function; call it to end the goroutine cleanly.
func (s *Store) Start(interval time.Duration) (stop func()) {
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				s.sweep()
			case <-done:
				return
			}
		}
	}()
	return func() { close(done) }
}

// sweep deletes every completed record whose TTL has passed. Running records are
// never evicted regardless of age — an execution in flight still owns its key.
func (s *Store) sweep() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for k, rec := range s.recs {
		if rec.state == completed && now.After(rec.expiresAt) {
			delete(s.recs, k)
		}
	}
}

// replay writes a completed record's stored response back to the caller. The
// Idempotent-Replay header tells the client this is a cached result, not a fresh
// execution. Header, then status, then body — the order net/http requires.
func replay(w http.ResponseWriter, rec *record) {
	for k, vs := range rec.header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("Idempotent-Replay", "true")
	w.WriteHeader(rec.status)
	w.Write(rec.body)
}

// finish decides what a first execution leaves behind (decision 3):
//   - status < 500 (success or 4xx): a deterministic outcome of the request.
//     Store it and mark completed so retries replay the same result.
//   - status >= 500: a transient server fault, which is exactly what the client
//     is retrying to get past. Drop the record so the next retry re-executes.
//
// Taken under the lock because it mutates the shared map and record.
func (s *Store) finish(key string, rec *record, cw *capture) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if cw.status >= 500 {
		delete(s.recs, key)
		return
	}
	rec.state = completed
	rec.status = cw.status
	rec.header = cw.Header().Clone()
	rec.body = cw.body.Bytes()
	rec.expiresAt = s.now().Add(s.ttl)
}

// capture wraps a ResponseWriter, forwarding everything the handler writes to
// the real client while also recording the status and body so we can store them
// for replay. status defaults to 200 because a handler that writes a body
// without calling WriteHeader implies 200 (same rule net/http uses).
type capture struct {
	http.ResponseWriter
	status      int
	body        bytes.Buffer
	wroteHeader bool
}

func (c *capture) WriteHeader(status int) {
	if c.wroteHeader {
		return // net/http ignores repeat calls; mirror that so status is accurate
	}
	c.status = status
	c.wroteHeader = true
	c.ResponseWriter.WriteHeader(status)
}

func (c *capture) Write(b []byte) (int, error) {
	if !c.wroteHeader {
		c.WriteHeader(http.StatusOK) // implicit 200 on first write
	}
	c.body.Write(b) // tee a copy for storage
	return c.ResponseWriter.Write(b)
}

// outcome is what check decided the middleware should do with a request.
type outcome int

const (
	outcomeExecute  outcome = iota // no live record: run the handler (this call owns the key)
	outcomeInFlight                // a first execution is still running
	outcomeMismatch                // key reused for a different request
	outcomeReplay                  // completed: return the stored response
)

// check is the atomic decision at the heart of the library. Holding the lock, it
// reads the current record's state and decides the outcome, so no state field is
// ever read unlocked (that would race with finish/sweep). For outcomeExecute it
// also creates and inserts the running record — the only place a key transitions
// nil->running, so at most one caller per key ever gets outcomeExecute.
func (s *Store) check(key string, fp [32]byte) (rec *record, out outcome) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.recs[key]; ok {
		// A completed record past its TTL is treated as absent: the retry
		// window has closed, so this counts as a fresh request. Running records
		// are never expired here — an execution in flight still owns the key.
		if !(existing.state == completed && s.now().After(existing.expiresAt)) {
			switch {
			case existing.fingerprint != fp:
				return existing, outcomeMismatch
			case existing.state == running:
				return existing, outcomeInFlight
			default:
				return existing, outcomeReplay
			}
		}
	}
	rec = &record{state: running, fingerprint: fp}
	s.recs[key] = rec
	return rec, outcomeExecute
}

// fingerprint reads r's body and returns a SHA-256 over method+path+body, which
// identifies "the same request". It restores r.Body so the handler can still
// read it. The separators keep fields from blurring together (e.g. so path "a"
// + body "b" can't collide with path "ab" + empty body).
func fingerprint(r *http.Request) ([32]byte, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return [32]byte{}, err
	}
	r.Body = io.NopCloser(bytes.NewReader(body))

	h := sha256.New()
	h.Write([]byte(r.Method))
	h.Write([]byte{0})
	h.Write([]byte(r.URL.Path))
	h.Write([]byte{0})
	h.Write(body)

	var fp [32]byte
	copy(fp[:], h.Sum(nil))
	return fp, nil
}
