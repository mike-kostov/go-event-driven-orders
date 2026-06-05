// Command loadgen drives sustained HTTP load at order-ingest and prints a
// client-side summary. It is a dev/test tool, not a deployed service.
//
//	go run . -rate=200 -duration=30s -concurrency=20 -poison-pct=10
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	target := flag.String("target", "http://localhost:8080", "order-ingest base URL")
	rate := flag.Int("rate", 100, "target requests per second")
	duration := flag.Duration("duration", 10*time.Second, "how long to run")
	concurrency := flag.Int("concurrency", 20, "number of concurrent workers")
	poisonPct := flag.Int("poison-pct", 0, "percent of requests that are illegal-transition poison")
	flag.Parse()

	client := &http.Client{Timeout: 5 * time.Second}
	var sent, accepted, rejected, errs atomic.Int64

	jobs := make(chan struct{}, *concurrency)
	var wg sync.WaitGroup
	for i := 0; i < *concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				sent.Add(1)
				code, err := fire(client, *target, *poisonPct)
				switch {
				case err != nil:
					errs.Add(1)
				case code == http.StatusAccepted:
					accepted.Add(1)
				default:
					rejected.Add(1)
				}
			}
		}()
	}

	start := time.Now()
	deadline := start.Add(*duration)
	ticker := time.NewTicker(time.Second / time.Duration(*rate))
	defer ticker.Stop()
	for time.Now().Before(deadline) {
		<-ticker.C
		select {
		case jobs <- struct{}{}:
		default: // workers saturated; skip this tick (backpressure)
		}
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start)

	fmt.Printf("\nloadgen summary\n")
	fmt.Printf("  target        %s\n", *target)
	fmt.Printf("  duration      %s (target rate %d/s, concurrency %d, poison %d%%)\n",
		elapsed.Round(time.Millisecond), *rate, *concurrency, *poisonPct)
	fmt.Printf("  sent          %d\n", sent.Load())
	fmt.Printf("  accepted(202) %d\n", accepted.Load())
	fmt.Printf("  rejected      %d\n", rejected.Load())
	fmt.Printf("  errors        %d\n", errs.Load())
	fmt.Printf("  achieved rate %.0f/s\n", float64(sent.Load())/elapsed.Seconds())
}

// fire sends one request: a valid order, or (poisonPct% of the time) an illegal
// transition on a fresh id. Returns the HTTP status code.
func fire(c *http.Client, target string, poisonPct int) (int, error) {
	if mrand.IntN(100) < poisonPct {
		return post(c, target+"/orders/"+newID()+"/deliver", nil)
	}
	body := []byte(`{"customer":"loadgen","items":[{"sku":"PIZZA","name":"Margherita","quantity":1,"unit_price_cents":1500}]}`)
	return post(c, target+"/orders", body)
}

func post(c *http.Client, url string, body []byte) (int, error) {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequest(http.MethodPost, url, r)
	if err != nil {
		return 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
