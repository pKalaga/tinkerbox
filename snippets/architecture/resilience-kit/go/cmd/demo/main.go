// Command demo runs an optional live Go HTTP server that wires `../demo.html`
// directly to the real goroutine-safe Go `resilience.Pipeline`!
//
// Usage:
//
//	cd snippets/architecture/resilience-kit/go
//	go run ./cmd/demo
//	# Open http://127.0.0.1:8765 in your browser
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	resilience "github.com/pKalaga/tinkerbox/snippets/architecture/resilience-kit/go"
)

type paymentReceipt struct {
	Tx      string `json:"tx"`
	Charged int    `json:"charged"`
	Mode    string `json:"mode"`
}

type callRequest struct {
	Key    string `json:"key"`
	Mode   string `json:"mode"`
	Amount int    `json:"amount"`
}

func main() {
	// Locate `demo.html` relative to this source file so `go run ./cmd/demo`
	// works regardless of your current working directory.
	_, currentFile, _, ok := runtime.Caller(0)
	if !ok {
		log.Fatal("could not determine source file location")
	}
	demoHTMLPath := filepath.Clean(filepath.Join(filepath.Dir(currentFile), "..", "..", "..", "demo.html"))

	cb, err := resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
		FailureThreshold: 3,
		RecoveryTimeout:  6 * time.Second,
		HalfOpenMaxCalls: 1,
	})
	if err != nil {
		log.Fatal(err)
	}
	bh, err := resilience.NewBulkhead(2, 0)
	if err != nil {
		log.Fatal(err)
	}
	idem, err := resilience.NewIdempotencyStore(30*time.Second, nil)
	if err != nil {
		log.Fatal(err)
	}
	pipeline := resilience.NewPipeline(cb, bh, idem, nil)

	// Atomic sequence generator gives every fresh downstream payment a unique ID.
	var txSeq atomic.Int64

	simulateDownstream := func(ctx context.Context, mode string, amount int) (paymentReceipt, error) {
		switch mode {
		case "slow":
			// Hold the Bulkhead slot long enough for a 5x burst to saturate both slots.
			select {
			case <-time.After(1200 * time.Millisecond):
			case <-ctx.Done():
				return paymentReceipt{}, ctx.Err()
			}
			id := txSeq.Add(1)
			return paymentReceipt{Tx: fmt.Sprintf("GO-TX-%04d", id), Charged: amount, Mode: "slow"}, nil

		case "failing":
			time.Sleep(80 * time.Millisecond)
			return paymentReceipt{}, errors.New("HTTP 503: Upstream payment gateway unavailable")

		default: // healthy
			time.Sleep(120 * time.Millisecond)
			id := txSeq.Add(1)
			return paymentReceipt{Tx: fmt.Sprintf("GO-TX-%04d", id), Charged: amount, Mode: "healthy"}, nil
		}
	}

	writeJSON := func(w http.ResponseWriter, status int, payload any) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(payload)
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && r.URL.Path != "/demo.html" {
			http.NotFound(w, r)
			return
		}
		htmlBytes, readErr := os.ReadFile(demoHTMLPath)
		if readErr != nil {
			http.Error(w, "demo.html not found: "+readErr.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(htmlBytes)
	})

	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, _ *http.Request) {
		snap := pipeline.Snapshot()
		writeJSON(w, http.StatusOK, map[string]any{
			"engine":          "go",
			"circuit_breaker": snap.CircuitBreaker,
			"bulkhead":        snap.Bulkhead,
			"idempotency":     snap.Idempotency,
			"history":         snap.History,
		})
	})

	mux.HandleFunc("POST /api/reset", func(w http.ResponseWriter, _ *http.Request) {
		pipeline.Reset()
		txSeq.Store(0)
		snap := pipeline.Snapshot()
		writeJSON(w, http.StatusOK, map[string]any{
			"engine":          "go",
			"circuit_breaker": snap.CircuitBreaker,
			"bulkhead":        snap.Bulkhead,
			"idempotency":     snap.Idempotency,
			"history":         snap.History,
		})
	})

	mux.HandleFunc("POST /api/call", func(w http.ResponseWriter, r *http.Request) {
		var req callRequest
		if decErr := json.NewDecoder(r.Body).Decode(&req); decErr != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body"})
			return
		}
		if req.Mode == "" {
			req.Mode = "healthy"
		}
		if req.Amount == 0 {
			req.Amount = 50
		}
		key := strings.TrimSpace(req.Key)

		receipt, replayed, execErr := resilience.Execute(
			r.Context(),
			pipeline,
			key,
			map[string]int{"amount": req.Amount},
			func(ctx context.Context) (paymentReceipt, error) {
				return simulateDownstream(ctx, req.Mode, req.Amount)
			},
		)

		snap := pipeline.Snapshot()
		var latest resilience.TraceEvent
		if len(snap.History) > 0 {
			latest = snap.History[0]
		}

		if execErr != nil {
			writeJSON(w, http.StatusOK, map[string]any{
				"engine":        "go",
				"ok":            false,
				"error_type":    latest.ErrorType,
				"error_message": execErr.Error(),
				"stopped_at":    latest.StoppedAt,
				"duration_ms":   latest.DurationMS,
				"state":         snap,
			})
			return
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"engine":      "go",
			"ok":          true,
			"value":       receipt,
			"replayed":    replayed,
			"stopped_at":  latest.StoppedAt,
			"duration_ms": latest.DurationMS,
			"state":       snap,
		})
	})

	addr := "127.0.0.1:8765"
	if envPort := os.Getenv("PORT"); envPort != "" {
		addr = "127.0.0.1:" + envPort
	}
	fmt.Printf("Resilience Kit live Go demo running at http://%s\n", addr)
	fmt.Println("Press Ctrl+C to stop.")
	log.Fatal(http.ListenAndServe(addr, mux))
}
