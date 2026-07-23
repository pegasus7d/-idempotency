package idempotency

import "time"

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
