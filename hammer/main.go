// Command hammer fires N concurrent requests at an idempotency-wrapped endpoint,
// all sharing one Idempotency-Key, and reports the distribution of responses.
//
// It exists to show the guarantee under real concurrency rather than in a test:
// whatever N is, the handler runs exactly once. Which outcome the other N-1
// requests get depends only on how long the handler takes —
//
//	fast handler: they arrive after it finished   -> replays
//	slow handler: they arrive while it is running -> 409s
//
// Run the example server first, then:
//
//	go run ./hammer -n 50
//	go run ./hammer -n 50 -key my-key -body '{"amount":250}'
package main

import (
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
)

func main() {
	n := flag.Int("n", 50, "number of concurrent requests")
	url := flag.String("url", "http://localhost:8080/pay", "endpoint to hit")
	key := flag.String("key", "hammer", "idempotency key shared by every request")
	body := flag.String("body", `{"amount":100}`, "request body")
	flag.Parse()

	var (
		start = make(chan struct{}) // barrier: every goroutine waits here
		wg    sync.WaitGroup
		mu    sync.Mutex
		seen  = map[string]int{}
	)

	for i := 0; i < *n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start // released all at once, so they contend for real

			label := send(*url, *key, *body)

			// Every goroutine writes this one map, so it needs the lock —
			// concurrent map writes are a hard runtime panic in Go. The HTTP
			// call stays outside the lock so the requests stay parallel.
			mu.Lock()
			seen[label]++
			mu.Unlock()
		}()
	}

	fmt.Printf("firing %d concurrent requests, key=%q\n\n", *n, *key)
	close(start) // starting gun: closing wakes every waiter at once
	wg.Wait()    // without this, main would exit and kill the goroutines

	labels := make([]string, 0, len(seen))
	for l := range seen {
		labels = append(labels, l)
	}
	sort.Strings(labels)
	for _, l := range labels {
		fmt.Printf("%4d x  %s\n", seen[l], l)
	}
}

// send performs one request and returns a one-line summary of the response,
// used as the grouping key for the distribution.
func send(url, key, body string) string {
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		return "ERROR: " + err.Error()
	}
	req.Header.Set("Idempotency-Key", key)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "ERROR: " + err.Error()
	}
	defer resp.Body.Close()

	b, _ := io.ReadAll(resp.Body)
	replay := resp.Header.Get("Idempotent-Replay")
	if replay == "" {
		replay = "-"
	}

	return fmt.Sprintf("%d %s | replay=%s | %s",
		resp.StatusCode, http.StatusText(resp.StatusCode),
		replay, strings.TrimSpace(string(b)))
}
