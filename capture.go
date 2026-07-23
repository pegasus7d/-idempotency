package idempotency

import (
	"bytes"
	"net/http"
)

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
