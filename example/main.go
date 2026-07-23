// Command example runs a tiny HTTP server that uses the idempotency middleware.
//
// A single POST /pay endpoint "creates a payment" by incrementing a counter and
// returning it as JSON. Wrapped in the middleware, sending the same request
// twice with the same Idempotency-Key charges once.
//
// Run it:
//
//	go run ./example
//
// Then, in another terminal:
//
//	curl -s -XPOST localhost:8080/pay -H 'Idempotency-Key: abc' -d '{"amount":100}'
//	curl -s -XPOST localhost:8080/pay -H 'Idempotency-Key: abc' -d '{"amount":100}'
//
// The counter is the same both times; the second response carries the header
// Idempotent-Replay: true.
package main

import (
	"encoding/json"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/debayanbiswas/idempotency"
)

func main() {
	store := idempotency.New(24 * time.Hour)
	stop := store.Start(time.Minute) // background eviction of expired keys
	defer stop()

	var payments atomic.Int64
	pay := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := payments.Add(1) // the side effect we want to happen at most once
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(map[string]int64{"payment_id": id})
	})

	http.Handle("/pay", store.Middleware(pay))
	log.Println("listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
