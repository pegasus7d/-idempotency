// Package idempotency provides HTTP middleware that makes POST endpoints safe
// to retry. A request carrying an Idempotency-Key header runs its handler at
// most once; later retries with the same key get a coherent, replayed response.
//
// In-memory, single node. See vectorshift-DESIGN.md for the decisions.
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
