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
