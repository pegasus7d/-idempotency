// Package idempotency provides HTTP middleware that makes POST endpoints safe
// to retry. A request carrying an Idempotency-Key header runs its handler at
// most once; later retries with the same key get a coherent, replayed response.
//
// In-memory, single node. See DESIGN.md for the decisions.
package idempotency

import (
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
		// not (completed and expired )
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

	// A handler that returns without calling WriteHeader relied on net/http's
	// implicit 200. capture.status is still 0 in that case, so normalize it —
	// otherwise replay would emit an invalid WriteHeader(0).
	status := cw.status
	if !cw.wroteHeader {
		status = http.StatusOK
	}

	if status >= 500 {
		delete(s.recs, key)
		return
	}
	rec.state = completed
	rec.status = status
	rec.header = cw.Header().Clone()
	rec.body = cw.body.Bytes()
	rec.expiresAt = s.now().Add(s.ttl)
}

// remove deletes a key's record under the lock. Used when an execution leaves
// nothing worth remembering (panic).
func (s *Store) remove(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.recs, key)
}
