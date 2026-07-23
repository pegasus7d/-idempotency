package idempotency

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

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
