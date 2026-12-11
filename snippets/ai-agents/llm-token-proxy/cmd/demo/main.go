package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"time"

	tokenproxy "github.com/pKalaga/tinkerbox/snippets/ai-agents/llm-token-proxy"
)

type compressRequest struct {
	Raw            string `json:"raw"`
	Mode           string `json:"mode"`
	CommandHint    string `json:"command_hint"`
	MaxTokens      int    `json:"max_tokens"`
	DedupThreshold int    `json:"dedup_threshold"`
	ContextLines   int    `json:"context_lines"`
}

type selfTestResponse struct {
	Command string            `json:"command"`
	Raw     string            `json:"raw"`
	Result  tokenproxy.Result `json:"result"`
}

func main() {
	host := flag.String("host", "127.0.0.1", "Bind host")
	port := flag.Int("port", 8765, "Bind port")
	flag.Parse()

	moduleRoot := locateModuleRoot()
	demoPath := filepath.Join(moduleRoot, "demo.html")

	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && r.URL.Path != "/demo.html" {
			http.NotFound(w, r)
			return
		}
		http.ServeFile(w, r, demoPath)
	})

	mux.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":     true,
			"engine": "go",
			"go":     runtime.Version(),
		})
	})

	mux.HandleFunc("/api/compress", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
			return
		}
		// Bound request body to 4 MiB to keep the local demo server safe.
		r.Body = http.MaxBytesReader(w, r.Body, 4<<20)
		var req compressRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
			return
		}

		mode, err := tokenproxy.ParseMode(req.Mode)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}

		res := tokenproxy.CompressString(req.Raw, tokenproxy.Options{
			Mode:            mode,
			CommandHint:     req.CommandHint,
			MaxTokens:       req.MaxTokens,
			DedupThreshold:  req.DedupThreshold,
			ContextLines:    req.ContextLines,
			AlwaysShowStats: true,
		})
		writeJSON(w, http.StatusOK, res)
	})

	// Safe fixed-command endpoint that runs this package's own `go test -v`
	// through the live Go compressor so users can inspect real subprocess output.
	mux.HandleFunc("/api/run-self-test", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()

		rawDir := filepath.Join(os.TempDir(), "snip-demo-logs")
		res, err := tokenproxy.RunCommand(ctx, "go", []string{"test", "-v", "-count=1", "."}, tokenproxy.Options{
			Mode:            tokenproxy.ModeAuto,
			CommandHint:     "go test -v -count=1 .",
			MaxTokens:       600,
			RawLogDir:       rawDir,
			AlwaysShowStats: true,
		})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}

		rawBytes := []byte("")
		if res.RawLogPath != "" {
			if data, readErr := os.ReadFile(res.RawLogPath); readErr == nil {
				rawBytes = data
			}
		}

		writeJSON(w, http.StatusOK, selfTestResponse{
			Command: "go test -v -count=1 .",
			Raw:     string(rawBytes),
			Result:  res,
		})
	})

	addr := fmt.Sprintf("%s:%d", *host, *port)
	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("LLM Token Proxy Lab (Live Go Engine) -> http://%s\n", addr)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server failed: %v", err)
	}
}

func locateModuleRoot() string {
	if _, err := os.Stat("demo.html"); err == nil {
		return "."
	}
	if _, file, _, ok := runtime.Caller(0); ok {
		return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
	}
	return "."
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("json encode error: %v", err)
	}
}
