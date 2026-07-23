package idempotency

import (
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is a manually advanced clock for TTL tests — no time.Sleep.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// size reports how many records the store currently holds.
func (s *Store) size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.recs)
}

// newRequest builds a POST with the given idempotency key and body.
func newRequest(key, body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/pay", strings.NewReader(body))
	if key != "" {
		r.Header.Set(headerKey, key)
	}
	return r
}

// TestSameKeyRunsHandlerOnce is the core guarantee: two identical requests with
// the same key execute the handler exactly once, and both callers get the same
// response.
func TestSameKeyRunsHandlerOnce(t *testing.T) {
	var calls atomic.Int32
	s := New(time.Hour)
	h := s.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte("ok"))
	}))

	for i := 0; i < 2; i++ {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, newRequest("k1", "body"))
		if rr.Code != http.StatusCreated {
			t.Fatalf("request %d: status = %d, want 201", i, rr.Code)
		}
		if got := rr.Body.String(); got != "ok" {
			t.Fatalf("request %d: body = %q, want %q", i, got, "ok")
		}
	}

	if n := calls.Load(); n != 1 {
		t.Fatalf("handler called %d times, want 1", n)
	}
}

// TestServerErrorAllowsReexecution checks decision 3 for 5xx: a first execution
// that 500s leaves no record, so the retry genuinely re-runs the handler.
func TestServerErrorAllowsReexecution(t *testing.T) {
	var calls atomic.Int32
	s := New(time.Hour)
	h := s.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte("ok"))
	}))

	rr1 := httptest.NewRecorder()
	h.ServeHTTP(rr1, newRequest("k1", "body"))
	if rr1.Code != http.StatusInternalServerError {
		t.Fatalf("first request: status = %d, want 500", rr1.Code)
	}

	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, newRequest("k1", "body"))
	if rr2.Code != http.StatusCreated {
		t.Fatalf("retry after 500: status = %d, want 201", rr2.Code)
	}

	if n := calls.Load(); n != 2 {
		t.Fatalf("handler called %d times, want 2 (re-executed after 500)", n)
	}
}

// TestClientErrorIsReplayed checks decision 3 for 4xx: a 400 is a deterministic
// outcome of the request, so it is stored and replayed, not re-executed.
func TestClientErrorIsReplayed(t *testing.T) {
	var calls atomic.Int32
	s := New(time.Hour)
	h := s.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))

	for i := 0; i < 2; i++ {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, newRequest("k1", "body"))
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("request %d: status = %d, want 400", i, rr.Code)
		}
	}

	if n := calls.Load(); n != 1 {
		t.Fatalf("handler called %d times, want 1 (4xx replayed)", n)
	}
}

// TestRetryAfterTTLReexecutes checks decision 4: once a completed record's TTL
// has passed, the same key is treated as a fresh request and re-executes. Uses
// a fake clock, never time.Sleep.
func TestRetryAfterTTLReexecutes(t *testing.T) {
	clock := &fakeClock{now: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)}
	var calls atomic.Int32
	s := New(time.Hour)
	s.now = clock.Now
	h := s.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))

	rr1 := httptest.NewRecorder()
	h.ServeHTTP(rr1, newRequest("k1", "body"))

	clock.Advance(2 * time.Hour) // past the 1h TTL

	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, newRequest("k1", "body"))

	if n := calls.Load(); n != 2 {
		t.Fatalf("handler called %d times, want 2 (re-executed after TTL)", n)
	}
}

// TestSweepEvictsExpiredKeepsRunning checks the janitor's sweep: an expired
// completed record is removed, but a running record is kept regardless of age.
func TestSweepEvictsExpiredKeepsRunning(t *testing.T) {
	clock := &fakeClock{now: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)}
	s := New(time.Hour)
	s.now = clock.Now

	// A completed record whose TTL is already in the past.
	s.recs["done"] = &record{state: completed, expiresAt: clock.Now().Add(-time.Minute)}
	// A running record with no expiry — an execution in flight.
	s.recs["live"] = &record{state: running}

	s.sweep()

	if _, ok := s.recs["done"]; ok {
		t.Fatal("sweep did not evict the expired completed record")
	}
	if _, ok := s.recs["live"]; !ok {
		t.Fatal("sweep wrongly evicted a running record")
	}
	if n := s.size(); n != 1 {
		t.Fatalf("store size = %d, want 1", n)
	}
}

// TestConcurrentDuplicatesRunOnce hammers one key with many simultaneous
// requests and asserts the handler runs exactly once. Every response must be
// coherent: the single winner gets the real 2xx, the racers that arrive while
// it runs get 409. Run with -race to prove there is no data race on the store.
func TestConcurrentDuplicatesRunOnce(t *testing.T) {
	const n = 50
	release := make(chan struct{})
	var calls atomic.Int32
	s := New(time.Hour)
	h := s.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		<-release // hold the winner open so the rest genuinely race in-flight
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte("ok"))
	}))

	codes := make([]int, n)
	var wg sync.WaitGroup
	var start sync.WaitGroup
	start.Add(1)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			start.Wait() // line everyone up so they fire together
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, newRequest("k1", "body"))
			codes[i] = rr.Code
		}(i)
	}
	start.Done() // fire

	// Wait until the winner is inside the handler, then release it. The winner
	// is whichever goroutine got isNew=true and incremented calls.
	for calls.Load() == 0 {
		runtime.Gosched()
	}
	close(release)
	wg.Wait()

	// The core guarantee: the handler body ran exactly once, no matter how the
	// 50 requests interleaved.
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler called %d times, want 1", got)
	}
	// Every response must be coherent. A racer that arrived while the winner was
	// running gets 409; one that arrived after it completed gets a replayed 201.
	// Both are valid; anything else is a bug.
	for i, c := range codes {
		if c != http.StatusCreated && c != http.StatusConflict {
			t.Fatalf("goroutine %d got status %d, want 201 or 409", i, c)
		}
	}
}

// TestPanicFreesKeyForRetry checks that a handler panic does not leave the key
// stuck running: the request fails with 500 and a later retry re-executes.
func TestPanicFreesKeyForRetry(t *testing.T) {
	var calls atomic.Int32
	s := New(time.Hour)
	h := s.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			panic("boom")
		}
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte("ok"))
	}))

	rr1 := httptest.NewRecorder()
	h.ServeHTTP(rr1, newRequest("k1", "body"))
	if rr1.Code != http.StatusInternalServerError {
		t.Fatalf("panicking request: status = %d, want 500", rr1.Code)
	}

	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, newRequest("k1", "body"))
	if rr2.Code != http.StatusCreated {
		t.Fatalf("retry after panic: status = %d, want 201", rr2.Code)
	}

	if n := calls.Load(); n != 2 {
		t.Fatalf("handler called %d times, want 2 (re-executed after panic)", n)
	}
}

// TestImplicitOKIsReplayed checks a handler that never calls WriteHeader (it
// relies on net/http's implicit 200): the stored status must normalize to 200
// so replay returns 200 instead of panicking on WriteHeader(0).
func TestImplicitOKIsReplayed(t *testing.T) {
	var calls atomic.Int32
	s := New(time.Hour)
	h := s.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1) // returns without writing a status or body
	}))

	rr1 := httptest.NewRecorder()
	h.ServeHTTP(rr1, newRequest("k1", "body"))
	if rr1.Code != http.StatusOK {
		t.Fatalf("first request: status = %d, want 200", rr1.Code)
	}

	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, newRequest("k1", "body"))
	if rr2.Code != http.StatusOK {
		t.Fatalf("replay: status = %d, want 200", rr2.Code)
	}
	if rr2.Header().Get("Idempotent-Replay") != "true" {
		t.Fatal("replay: missing Idempotent-Replay header")
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("handler called %d times, want 1", n)
	}
}

// TestInFlightRetryGets409 checks decision 1: a retry that arrives while the
// first execution is still running is rejected with 409, and the first request
// still completes normally.
func TestInFlightRetryGets409(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})
	s := New(time.Hour)
	h := s.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release // hold the first execution open
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte("ok"))
	}))

	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, newRequest("k1", "body"))
		firstDone <- rr
	}()

	<-started // first request is now inside the handler, holding the key

	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, newRequest("k1", "body"))
	if rr2.Code != http.StatusConflict {
		t.Fatalf("in-flight retry: status = %d, want 409", rr2.Code)
	}

	close(release)
	first := <-firstDone
	if first.Code != http.StatusCreated {
		t.Fatalf("first request: status = %d, want 201", first.Code)
	}
	if got := first.Body.String(); got != "ok" {
		t.Fatalf("first request: body = %q, want %q", got, "ok")
	}
}

// TestSameKeyDifferentBodyGets422 checks decision 2: reusing a key for a
// different request is rejected with 422, and the handler does not run again.
func TestSameKeyDifferentBodyGets422(t *testing.T) {
	var calls atomic.Int32
	s := New(time.Hour)
	h := s.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))

	rr1 := httptest.NewRecorder()
	h.ServeHTTP(rr1, newRequest("k1", "body-A"))
	if rr1.Code != http.StatusCreated {
		t.Fatalf("first request: status = %d, want 201", rr1.Code)
	}

	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, newRequest("k1", "body-B"))
	if rr2.Code != http.StatusUnprocessableEntity {
		t.Fatalf("mismatched retry: status = %d, want 422", rr2.Code)
	}

	if n := calls.Load(); n != 1 {
		t.Fatalf("handler called %d times, want 1", n)
	}
}
