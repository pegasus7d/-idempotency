package idempotency

import (
	"bytes"
	"crypto/sha256"
	"io"
	"net/http"
)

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
