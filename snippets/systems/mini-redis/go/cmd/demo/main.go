package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	miniredis "github.com/pKalaga/tinkerbox/snippets/systems/mini-redis/go"
)

// labController owns the live Engine instance behind demo.html, allowing the
// browser UI to trigger real writes, real SIGKILL + torn-write simulations,
// real WAL recovery, and real POSIX atomic compaction on disk.
type labController struct {
	mu           sync.Mutex
	dir          string
	policy       miniredis.FsyncPolicy
	engine       *miniredis.Engine
	crashed      bool
	lastRecovery *miniredis.RecoveryReport
	lastError    string
}

func newLabController(dir string, policy miniredis.FsyncPolicy) (*labController, error) {
	eng, err := miniredis.Open(miniredis.Config{
		Dir:         dir,
		FsyncPolicy: policy,
	})
	if err != nil {
		return nil, err
	}
	rec := eng.Recovery()
	return &labController{
		dir:          dir,
		policy:       policy,
		engine:       eng,
		lastRecovery: &rec,
	}, nil
}

func (lc *labController) stateLocked() map[string]any {
	frames, walBytes, walErr := miniredis.InspectWAL(lc.dir)
	if frames == nil {
		frames = []miniredis.WALFrameInfo{}
	}

	out := map[string]any{
		"mode":          "live-go",
		"status":        "running",
		"fsync_policy":  lc.policy.String(),
		"wal_bytes":     walBytes,
		"wal_frames":    frames,
		"last_recovery": lc.lastRecovery,
		"last_error":    lc.lastError,
		"server_now_ms": time.Now().UTC().UnixMilli(),
	}
	if walErr != nil {
		out["wal_inspect_error"] = walErr.Error()
	}

	if lc.crashed || lc.engine == nil {
		out["status"] = "crashed"
		out["entries"] = []miniredis.EntryView{}
		out["stats"] = nil
		return out
	}

	st, _ := lc.engine.Stats()
	views, _ := lc.engine.SnapshotViews()
	if views == nil {
		views = []miniredis.EntryView{}
	}
	out["stats"] = st
	out["entries"] = views
	return out
}

func (lc *labController) handleState(w http.ResponseWriter, r *http.Request) {
	lc.mu.Lock()
	defer lc.mu.Unlock()
	writeJSON(w, http.StatusOK, lc.stateLocked())
}

func (lc *labController) handleExec(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Command string `json:"command"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body"})
		return
	}

	lc.mu.Lock()
	defer lc.mu.Unlock()

	if lc.crashed || lc.engine == nil {
		writeJSON(w, http.StatusConflict, map[string]any{
			"error": "Engine is crashed (in-memory state lost). Click Recover from WAL first.",
			"state": lc.stateLocked(),
		})
		return
	}

	args := miniredis.ParseCommandLine(body.Command)
	if len(args) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "empty command"})
		return
	}

	var buf bytes.Buffer
	rw := miniredis.NewRESPWriter(&buf)
	miniredis.DispatchRESP(lc.engine, args, rw)
	_ = rw.Flush()

	lc.lastError = ""
	writeJSON(w, http.StatusOK, map[string]any{
		"raw_resp": buf.String(),
		"reply":    formatRESPReply(buf.String()),
		"state":    lc.stateLocked(),
	})
}

func (lc *labController) handleCrash(w http.ResponseWriter, r *http.Request) {
	var body struct {
		TornTail   bool `json:"torn_tail"`
		CorruptMid bool `json:"corrupt_mid"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)

	lc.mu.Lock()
	defer lc.mu.Unlock()

	if lc.engine != nil && !lc.crashed {
		var tail []byte
		if body.TornTail {
			// Append a realistic truncated SET frame: valid 4-byte length prefix (42 bytes)
			// followed by only 7 bytes of partial CRC + Op before "power loss".
			tail = []byte{0x00, 0x00, 0x00, 0x2a, 0xde, 0xad, 0xbe, 0xef, 0x01, 0x00, 0x00}
		}
		if err := lc.engine.SimulateCrash(tail); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		lc.engine = nil
		lc.crashed = true
	}

	if body.CorruptMid {
		// Flip one bit inside the first record's body (only if >= 2 frames exist)
		// to demonstrate fail-fast ErrCorruptWAL protection against silent data loss.
		walPath := filepath.Join(lc.dir, "wal.log")
		raw, err := os.ReadFile(walPath)
		if err == nil && len(raw) > 25 {
			raw[20] ^= 0xFF
			_ = os.WriteFile(walPath, raw, 0o644)
		}
	}

	lc.lastError = ""
	writeJSON(w, http.StatusOK, map[string]any{
		"message": "Simulated SIGKILL: in-memory map wiped; wal.log preserved on disk.",
		"state":   lc.stateLocked(),
	})
}

func (lc *labController) handleRecover(w http.ResponseWriter, r *http.Request) {
	lc.mu.Lock()
	defer lc.mu.Unlock()

	if lc.engine != nil && !lc.crashed {
		writeJSON(w, http.StatusOK, map[string]any{
			"message": "Engine is already running.",
			"state":   lc.stateLocked(),
		})
		return
	}

	eng, err := miniredis.Open(miniredis.Config{
		Dir:         lc.dir,
		FsyncPolicy: lc.policy,
	})
	if err != nil {
		lc.lastError = err.Error()
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
			"error": err.Error(),
			"state": lc.stateLocked(),
		})
		return
	}

	rec := eng.Recovery()
	lc.engine = eng
	lc.crashed = false
	lc.lastRecovery = &rec
	lc.lastError = ""

	writeJSON(w, http.StatusOK, map[string]any{
		"recovery": rec,
		"state":    lc.stateLocked(),
	})
}

func (lc *labController) handleCompact(w http.ResponseWriter, r *http.Request) {
	lc.mu.Lock()
	defer lc.mu.Unlock()

	if lc.crashed || lc.engine == nil {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "Engine is crashed; recover first."})
		return
	}
	res, err := lc.engine.Compact()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"compact": res,
		"state":   lc.stateLocked(),
	})
}

func (lc *labController) handlePolicy(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Policy string `json:"policy"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON"})
		return
	}
	pol, err := miniredis.ParseFsyncPolicy(body.Policy)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}

	lc.mu.Lock()
	defer lc.mu.Unlock()

	lc.policy = pol
	if lc.engine != nil && !lc.crashed {
		_ = lc.engine.Close()
		eng, openErr := miniredis.Open(miniredis.Config{Dir: lc.dir, FsyncPolicy: pol})
		if openErr != nil {
			lc.lastError = openErr.Error()
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": openErr.Error()})
			return
		}
		lc.engine = eng
	}
	writeJSON(w, http.StatusOK, map[string]any{"state": lc.stateLocked()})
}

func (lc *labController) handleReset(w http.ResponseWriter, r *http.Request) {
	lc.mu.Lock()
	defer lc.mu.Unlock()

	if lc.engine != nil {
		_ = lc.engine.Close()
		lc.engine = nil
	}
	_ = os.RemoveAll(lc.dir)
	eng, err := miniredis.Open(miniredis.Config{Dir: lc.dir, FsyncPolicy: lc.policy})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	rec := eng.Recovery()
	lc.engine = eng
	lc.crashed = false
	lc.lastRecovery = &rec
	lc.lastError = ""
	writeJSON(w, http.StatusOK, map[string]any{"state": lc.stateLocked()})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func formatRESPReply(raw string) string {
	if raw == "" {
		return "(empty)"
	}
	switch raw[0] {
	case '+':
		return strings.TrimSuffix(raw[1:], "\r\n")
	case '-':
		return "ERR: " + strings.TrimSuffix(raw[1:], "\r\n")
	case ':':
		return "(integer) " + strings.TrimSuffix(raw[1:], "\r\n")
	case '$':
		if strings.HasPrefix(raw, "$-1") {
			return "(nil)"
		}
		if idx := strings.Index(raw, "\r\n"); idx >= 0 {
			rest := raw[idx+2:]
			return strings.TrimSuffix(rest, "\r\n")
		}
	case '*':
		lines := strings.Split(strings.TrimSuffix(raw, "\r\n"), "\r\n")
		var items []string
		for i := 1; i+1 < len(lines); i += 2 {
			items = append(items, lines[i+1])
		}
		if len(items) == 0 {
			return "(empty array)"
		}
		return "[" + strings.Join(items, ", ") + "]"
	}
	return strings.TrimSpace(raw)
}

func main() {
	addr := flag.String("addr", "127.0.0.1:8088", "HTTP listen address for interactive lab")
	dir := flag.String("dir", "", "WAL directory (defaults to a fresh temp directory)")
	flag.Parse()

	workDir := *dir
	if workDir == "" {
		tmp, err := os.MkdirTemp("", "miniredis-lab-*")
		if err != nil {
			log.Fatalf("create temp dir: %v", err)
		}
		workDir = tmp
		defer func() { _ = os.RemoveAll(tmp) }()
	}

	ctrl, err := newLabController(workDir, miniredis.FsyncAlways)
	if err != nil {
		log.Fatalf("init lab controller: %v", err)
	}
	defer func() {
		if ctrl.engine != nil {
			_ = ctrl.engine.Close()
		}
	}()

	// Locate demo.html relative to either go/ or snippet root.
	demoPath := filepath.Join("..", "demo.html")
	if _, err := os.Stat(demoPath); err != nil {
		demoPath = "demo.html"
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		http.ServeFile(w, r, demoPath)
	})
	mux.HandleFunc("/api/state", ctrl.handleState)
	mux.HandleFunc("/api/exec", ctrl.handleExec)
	mux.HandleFunc("/api/crash", ctrl.handleCrash)
	mux.HandleFunc("/api/recover", ctrl.handleRecover)
	mux.HandleFunc("/api/compact", ctrl.handleCompact)
	mux.HandleFunc("/api/policy", ctrl.handlePolicy)
	mux.HandleFunc("/api/reset", ctrl.handleReset)

	fmt.Printf("Mini-Redis Interactive Lab running at http://%s (WAL dir: %s)\n", *addr, workDir)
	log.Fatal(http.ListenAndServe(*addr, mux))
}
