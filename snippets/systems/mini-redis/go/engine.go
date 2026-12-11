package miniredis

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	defaultCommandQueueSize   = 256
	defaultActiveTTLInterval  = 100 * time.Millisecond
	defaultEverySecInterval   = 1 * time.Second
	activeTTLSampleSize       = 20
	activeTTLMaxRounds        = 4
)

var (
	// ErrEngineClosed is returned when a command targets a stopped Engine.
	ErrEngineClosed = errors.New("miniredis: engine is closed")

	// ErrInvalidTTL is returned when SET receives a negative TTL.
	ErrInvalidTTL = errors.New("ERR invalid expire time")

	// ErrCompactionInProgress prevents overlapping WAL rewrites.
	ErrCompactionInProgress = errors.New("miniredis: WAL compaction already in progress")
)

// Config controls Engine durability, clock injection, and background tick cadences.
type Config struct {
	// Dir is the directory holding wal.log and temporary compaction files.
	Dir string

	// FsyncPolicy selects always, everysec (default), or no.
	FsyncPolicy FsyncPolicy

	// Clock overrides system time for deterministic tests (defaults to RealClock).
	Clock Clock

	// ActiveTTLInterval controls how often the actor runs Redis-style sampled
	// expiration. Zero uses defaultActiveTTLInterval; negative disables the timer.
	ActiveTTLInterval time.Duration

	// FsyncInterval overrides the 1-second tick used when FsyncPolicy == FsyncEverySec.
	FsyncInterval time.Duration

	// CommandQueueSize bounds concurrent callers waiting for the actor loop.
	CommandQueueSize int
}

// Stats exposes operational counters for INFO and the interactive HTML lab.
type Stats struct {
	Keys            int            `json:"keys"`
	ExpiringKeys    int            `json:"expiring_keys"`
	WALSizeBytes    int64          `json:"wal_size_bytes"`
	FsyncPolicy     string         `json:"fsync_policy"`
	CommandsTotal   uint64         `json:"commands_total"`
	Hits            uint64         `json:"hits"`
	Misses          uint64         `json:"misses"`
	ExpiredPassive  uint64         `json:"expired_passive"`
	ExpiredActive   uint64         `json:"expired_active"`
	Compactions     uint64         `json:"compactions"`
	Recovery        RecoveryReport `json:"recovery"`
}

// EntryView is a read-only snapshot of a live key for diagnostics and demo.html.
type EntryView struct {
	Key        string `json:"key"`
	Value      string `json:"value"`
	ExpireAtMs int64  `json:"expire_at_ms"`
	TTLMs      int64  `json:"ttl_ms"` // -1 if persistent
}

// CompactResult reports space savings from an atomic online WAL compaction.
type CompactResult struct {
	KeysWritten  int   `json:"keys_written"`
	DeltaRecords int   `json:"delta_records"`
	OldBytes     int64 `json:"old_bytes"`
	NewBytes     int64 `json:"new_bytes"`
}

// entry is the in-memory value + absolute expiration timestamp stored in the actor's map.
type entry struct {
	value      []byte
	expireAtMs int64 // 0 means no expiration
}

func (e entry) isExpired(nowMs int64) bool {
	return e.expireAtMs > 0 && nowMs >= e.expireAtMs
}

type cmdKind int

const (
	cmdSet cmdKind = iota
	cmdGet
	cmdDel
	cmdExists
	cmdExpire
	cmdPTTL
	cmdKeys
	cmdDBSize
	cmdFlushDB
	cmdStats
	cmdSnapshotViews
	cmdActiveExpire
	cmdCompactStart
	cmdCompactFinish
	cmdCompactAbort
	cmdSync
)

type cmdRequest struct {
	kind       cmdKind
	key        string
	keys       []string
	value      []byte
	ttl        time.Duration
	pattern    string
	tmpFile    *os.File
	tmpPath    string
	reply      chan cmdResponse
}

type cmdResponse struct {
	val           []byte
	found         bool
	intVal        int64
	strList       []string
	stats         Stats
	views         []EntryView
	compactSnap   []Record
	compactResult CompactResult
	err           error
}

// Engine is a Redis-inspired, single-writer actor Key-Value store with hybrid
// TTL expiration, CRC32 binary WAL durability, crash recovery, and online compaction.
//
// Concurrency design (Redis model):
// Every state mutation and map read flows through one dedicated actor goroutine
// (`run()`). That eliminates mutex contention on the hot path, guarantees
// linearizable ordering between memory and WAL, and lets compaction capture
// concurrent writes in an ordered delta slice without stopping the world.
type Engine struct {
	cfg      Config
	clock    Clock
	recovery RecoveryReport

	// Actor-owned state (accessed ONLY by run() after Open returns):
	data         map[string]entry
	expiring     map[string]struct{}
	wal          *WAL
	stats        Stats
	compacting   bool
	compactDelta []Record

	cmdCh     chan cmdRequest
	stopCh    chan struct{}
	crashFlag bool // protected by stopOnce + channel synchronization
	stopOnce  sync.Once
	done      chan struct{}
}

// Open initializes an Engine in cfg.Dir, replays any existing wal.log (repairing
// a trailing torn write if present), and starts the single-writer actor loop.
func Open(cfg Config) (*Engine, error) {
	if cfg.Dir == "" {
		return nil, errors.New("miniredis: Config.Dir is required")
	}
	if cfg.Clock == nil {
		cfg.Clock = RealClock{}
	}
	if cfg.ActiveTTLInterval == 0 {
		cfg.ActiveTTLInterval = defaultActiveTTLInterval
	}
	if cfg.FsyncInterval <= 0 {
		cfg.FsyncInterval = defaultEverySecInterval
	}
	if cfg.CommandQueueSize <= 0 {
		cfg.CommandQueueSize = defaultCommandQueueSize
	}

	e := &Engine{
		cfg:      cfg,
		clock:    cfg.Clock,
		data:     make(map[string]entry),
		expiring: make(map[string]struct{}),
		cmdCh:    make(chan cmdRequest, cfg.CommandQueueSize),
		stopCh:   make(chan struct{}),
		done:     make(chan struct{}),
	}

	nowMs := e.clock.Now().UnixMilli()
	expiredSkipped := 0

	wal, report, err := OpenWAL(cfg.Dir, cfg.FsyncPolicy, func(rec Record) {
		e.applyReplayRecord(rec, nowMs, &expiredSkipped)
	})
	if err != nil {
		return nil, err
	}
	report.ExpiredSkipped = expiredSkipped

	e.wal = wal
	e.recovery = report
	e.stats = Stats{
		Keys:         len(e.data),
		ExpiringKeys: len(e.expiring),
		WALSizeBytes: wal.Size(),
		FsyncPolicy:  cfg.FsyncPolicy.String(),
		Recovery:     report,
	}

	go e.run()
	return e, nil
}

// Recovery returns the startup WAL replay report.
func (e *Engine) Recovery() RecoveryReport {
	return e.recovery
}

// Dir returns the storage directory path.
func (e *Engine) Dir() string {
	return e.cfg.Dir
}

// Set stores key -> value with an optional TTL (ttl == 0 means persistent).
// Write-Ahead Invariant: the WAL frame is persisted BEFORE mutating memory.
func (e *Engine) Set(key string, value []byte, ttl time.Duration) error {
	if ttl < 0 {
		return ErrInvalidTTL
	}
	valCopy := cloneBytes(value)
	resp, err := e.call(cmdRequest{kind: cmdSet, key: key, value: valCopy, ttl: ttl})
	if err != nil {
		return err
	}
	return resp.err
}

// Get retrieves the value for key, returning (nil, false) if missing or expired.
func (e *Engine) Get(key string) ([]byte, bool, error) {
	resp, err := e.call(cmdRequest{kind: cmdGet, key: key})
	if err != nil {
		return nil, false, err
	}
	return resp.val, resp.found, resp.err
}

// Del removes one or more keys and returns the number of keys actually deleted.
func (e *Engine) Del(keys ...string) (int64, error) {
	resp, err := e.call(cmdRequest{kind: cmdDel, keys: keys})
	if err != nil {
		return 0, err
	}
	return resp.intVal, resp.err
}

// Exists reports whether key currently exists and has not expired.
func (e *Engine) Exists(key string) (bool, error) {
	resp, err := e.call(cmdRequest{kind: cmdExists, key: key})
	if err != nil {
		return false, err
	}
	return resp.found, resp.err
}

// Expire sets a TTL on an existing key. Returns true if the key existed.
// Passing ttl <= 0 immediately deletes the key (matching Redis EXPIRE semantics).
func (e *Engine) Expire(key string, ttl time.Duration) (bool, error) {
	resp, err := e.call(cmdRequest{kind: cmdExpire, key: key, ttl: ttl})
	if err != nil {
		return false, err
	}
	return resp.found, resp.err
}

// PTTL returns remaining time-to-live in milliseconds:
//   -2 if the key does not exist (or expired)
//   -1 if the key exists without an expiration
//   >=0 remaining milliseconds otherwise
func (e *Engine) PTTL(key string) (int64, error) {
	resp, err := e.call(cmdRequest{kind: cmdPTTL, key: key})
	if err != nil {
		return -2, err
	}
	return resp.intVal, resp.err
}

// TTL returns remaining time-to-live in whole seconds (-2 missing, -1 persistent).
func (e *Engine) TTL(key string) (int64, error) {
	ms, err := e.PTTL(key)
	if err != nil || ms < 0 {
		return ms, err
	}
	return (ms + 999) / 1000, nil
}

// Keys returns all live keys matching an optional glob pattern ("*" or "prefix*").
func (e *Engine) Keys(pattern string) ([]string, error) {
	resp, err := e.call(cmdRequest{kind: cmdKeys, pattern: pattern})
	if err != nil {
		return nil, err
	}
	return resp.strList, resp.err
}

// DBSize returns the number of live, non-expired keys.
func (e *Engine) DBSize() (int64, error) {
	resp, err := e.call(cmdRequest{kind: cmdDBSize})
	if err != nil {
		return 0, err
	}
	return resp.intVal, resp.err
}

// FlushDB removes all keys and records an OpFlush barrier in the WAL.
func (e *Engine) FlushDB() error {
	resp, err := e.call(cmdRequest{kind: cmdFlushDB})
	if err != nil {
		return err
	}
	return resp.err
}

// Stats returns current operational counters and WAL metrics.
func (e *Engine) Stats() (Stats, error) {
	resp, err := e.call(cmdRequest{kind: cmdStats})
	if err != nil {
		return Stats{}, err
	}
	return resp.stats, resp.err
}

// SnapshotViews returns sorted read-only views of all live keys for the HTML lab.
func (e *Engine) SnapshotViews() ([]EntryView, error) {
	resp, err := e.call(cmdRequest{kind: cmdSnapshotViews})
	if err != nil {
		return nil, err
	}
	return resp.views, resp.err
}

// ActiveExpireNow runs one bounded Redis-style active TTL expiration cycle
// immediately. Useful for deterministic FakeClock tests and the HTML lab.
func (e *Engine) ActiveExpireNow() (int64, error) {
	resp, err := e.call(cmdRequest{kind: cmdActiveExpire})
	if err != nil {
		return 0, err
	}
	return resp.intVal, resp.err
}

// Sync explicitly fsyncs any dirty WAL buffers to disk.
func (e *Engine) Sync() error {
	resp, err := e.call(cmdRequest{kind: cmdSync})
	if err != nil {
		return err
	}
	return resp.err
}

// Compact performs an online two-phase atomic WAL rewrite (BGREWRITEAOF):
//  1. Actor snapshots live non-expired keys and begins buffering concurrent deltas.
//  2. Caller goroutine writes the snapshot to wal.log.compact.tmp and fsyncs it
//     WITHOUT blocking the actor loop from serving reads/writes.
//  3. Actor drains the delta buffer into the temp file, fsyncs, atomically renames
//     over wal.log, fsyncs the parent directory, and swaps the active FD.
func (e *Engine) Compact() (CompactResult, error) {
	// Phase 1: fast in-memory snapshot under the actor.
	startResp, err := e.call(cmdRequest{kind: cmdCompactStart})
	if err != nil {
		return CompactResult{}, err
	}
	if startResp.err != nil {
		return CompactResult{}, startResp.err
	}

	// Phase 2: heavy disk I/O runs OFF the actor goroutine.
	tmpFile, tmpPath, err := BeginCompactTemp(e.cfg.Dir)
	if err != nil {
		_, _ = e.call(cmdRequest{kind: cmdCompactAbort})
		return CompactResult{}, err
	}

	for _, rec := range startResp.compactSnap {
		if _, wErr := WriteRecordTo(tmpFile, rec); wErr != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			_, _ = e.call(cmdRequest{kind: cmdCompactAbort})
			return CompactResult{}, fmt.Errorf("write compaction snapshot: %w", wErr)
		}
	}
	// Pre-sync the bulk snapshot off the hot path so Phase 3 cutover only syncs the small delta.
	if sErr := tmpFile.Sync(); sErr != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		_, _ = e.call(cmdRequest{kind: cmdCompactAbort})
		return CompactResult{}, fmt.Errorf("pre-sync compaction snapshot: %w", sErr)
	}

	// Phase 3: atomic delta drain + rename + dir fsync under the actor.
	finishResp, err := e.call(cmdRequest{
		kind:    cmdCompactFinish,
		tmpFile: tmpFile,
		tmpPath: tmpPath,
	})
	if err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return CompactResult{}, err
	}
	if finishResp.err != nil {
		return CompactResult{}, finishResp.err
	}
	res := finishResp.compactResult
	res.KeysWritten = len(startResp.compactSnap)
	return res, nil
}

// Close gracefully flushes the WAL and terminates the actor goroutine.
func (e *Engine) Close() error {
	e.stopOnce.Do(func() {
		close(e.stopCh)
	})
	<-e.done
	return nil
}

// SimulateCrash aborts the actor immediately WITHOUT fsyncing the WAL,
// optionally appending tornTailBytes to wal.log to mimic a mid-write SIGKILL
// or power loss. Safe under `go test -race`.
func (e *Engine) SimulateCrash(tornTailBytes []byte) error {
	e.stopOnce.Do(func() {
		e.crashFlag = true
		close(e.stopCh)
	})
	<-e.done

	if len(tornTailBytes) > 0 {
		f, err := os.OpenFile(filepath.Join(e.cfg.Dir, walFileName), os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		_, wErr := f.Write(tornTailBytes)
		cErr := f.Close()
		if wErr != nil {
			return wErr
		}
		return cErr
	}
	return nil
}

// call submits a request to the single-writer actor and waits for its response.
func (e *Engine) call(req cmdRequest) (cmdResponse, error) {
	req.reply = make(chan cmdResponse, 1)
	select {
	case e.cmdCh <- req:
	case <-e.done:
		return cmdResponse{}, ErrEngineClosed
	}

	select {
	case resp := <-req.reply:
		return resp, nil
	case <-e.done:
		return cmdResponse{}, ErrEngineClosed
	}
}

// run is the single-writer event loop (authentic Redis actor model).
func (e *Engine) run() {
	defer close(e.done)

	var activeTTLCh <-chan time.Time
	var activeTTLTicker *time.Ticker
	if e.cfg.ActiveTTLInterval > 0 {
		activeTTLTicker = time.NewTicker(e.cfg.ActiveTTLInterval)
		activeTTLCh = activeTTLTicker.C
		defer activeTTLTicker.Stop()
	}

	var fsyncCh <-chan time.Time
	var fsyncTicker *time.Ticker
	if e.cfg.FsyncPolicy == FsyncEverySec {
		fsyncTicker = time.NewTicker(e.cfg.FsyncInterval)
		fsyncCh = fsyncTicker.C
		defer fsyncTicker.Stop()
	}

	for {
		select {
		case req := <-e.cmdCh:
			req.reply <- e.handle(req)

		case <-activeTTLCh:
			e.activeExpireCycle()

		case <-fsyncCh:
			_ = e.wal.Sync()

		case <-e.stopCh:
			if e.crashFlag {
				// Mimic SIGKILL: drop the FD without calling Sync().
				if e.wal.file != nil {
					_ = e.wal.file.Close()
					e.wal.file = nil
				}
				return
			}
			_ = e.wal.Close()
			return
		}
	}
}

func (e *Engine) handle(req cmdRequest) cmdResponse {
	e.stats.CommandsTotal++
	nowMs := e.clock.Now().UnixMilli()

	switch req.kind {
	case cmdSet:
		var expireAtMs int64
		if req.ttl > 0 {
			expireAtMs = nowMs + req.ttl.Milliseconds()
		}
		rec := Record{
			Op:         OpSet,
			ExpireAtMs: expireAtMs,
			Key:        req.key,
			Value:      req.value,
		}
		// Write-Ahead Invariant: persist to WAL before updating memory.
		if err := e.appendWAL(rec); err != nil {
			return cmdResponse{err: err}
		}
		e.data[req.key] = entry{value: req.value, expireAtMs: expireAtMs}
		if expireAtMs > 0 {
			e.expiring[req.key] = struct{}{}
		} else {
			delete(e.expiring, req.key)
		}
		return cmdResponse{}

	case cmdGet:
		ent, ok := e.getLiveEntry(req.key, nowMs)
		if !ok {
			e.stats.Misses++
			return cmdResponse{found: false}
		}
		e.stats.Hits++
		return cmdResponse{val: cloneBytes(ent.value), found: true}

	case cmdDel:
		var deleted int64
		for _, k := range req.keys {
			// Check existence (even if expired, we clean it up cleanly).
			ent, ok := e.data[k]
			if !ok {
				continue
			}
			expired := ent.isExpired(nowMs)
			if err := e.appendWAL(Record{Op: OpDel, Key: k}); err != nil {
				return cmdResponse{intVal: deleted, err: err}
			}
			delete(e.data, k)
			delete(e.expiring, k)
			if expired {
				e.stats.ExpiredPassive++
			} else {
				deleted++
			}
		}
		return cmdResponse{intVal: deleted}

	case cmdExists:
		_, ok := e.getLiveEntry(req.key, nowMs)
		return cmdResponse{found: ok}

	case cmdExpire:
		ent, ok := e.getLiveEntry(req.key, nowMs)
		if !ok {
			return cmdResponse{found: false}
		}
		if req.ttl <= 0 {
			// Non-positive TTL immediately deletes the key (Redis EXPIRE contract).
			if err := e.appendWAL(Record{Op: OpDel, Key: req.key}); err != nil {
				return cmdResponse{err: err}
			}
			delete(e.data, req.key)
			delete(e.expiring, req.key)
			return cmdResponse{found: true}
		}
		expireAtMs := nowMs + req.ttl.Milliseconds()
		if err := e.appendWAL(Record{Op: OpExpire, ExpireAtMs: expireAtMs, Key: req.key}); err != nil {
			return cmdResponse{err: err}
		}
		ent.expireAtMs = expireAtMs
		e.data[req.key] = ent
		e.expiring[req.key] = struct{}{}
		return cmdResponse{found: true}

	case cmdPTTL:
		ent, ok := e.getLiveEntry(req.key, nowMs)
		if !ok {
			return cmdResponse{intVal: -2}
		}
		if ent.expireAtMs == 0 {
			return cmdResponse{intVal: -1}
		}
		rem := ent.expireAtMs - nowMs
		if rem < 0 {
			rem = 0
		}
		return cmdResponse{intVal: rem}

	case cmdKeys:
		// Sweep expired entries lazily while collecting matches.
		var matched []string
		for k := range e.data {
			if _, ok := e.getLiveEntry(k, nowMs); !ok {
				continue
			}
			if matchGlob(req.pattern, k) {
				matched = append(matched, k)
			}
		}
		sort.Strings(matched)
		return cmdResponse{strList: matched}

	case cmdDBSize:
		var count int64
		for k := range e.data {
			if _, ok := e.getLiveEntry(k, nowMs); ok {
				count++
			}
		}
		return cmdResponse{intVal: count}

	case cmdFlushDB:
		if err := e.appendWAL(Record{Op: OpFlush}); err != nil {
			return cmdResponse{err: err}
		}
		clear(e.data)
		clear(e.expiring)
		return cmdResponse{}

	case cmdStats:
		s := e.stats
		s.Keys = len(e.data)
		s.ExpiringKeys = len(e.expiring)
		s.WALSizeBytes = e.wal.Size()
		return cmdResponse{stats: s}

	case cmdSnapshotViews:
		views := make([]EntryView, 0, len(e.data))
		for k := range e.data {
			ent, ok := e.getLiveEntry(k, nowMs)
			if !ok {
				continue
			}
			ttlMs := int64(-1)
			if ent.expireAtMs > 0 {
				ttlMs = ent.expireAtMs - nowMs
				if ttlMs < 0 {
					ttlMs = 0
				}
			}
			views = append(views, EntryView{
				Key:        k,
				Value:      string(ent.value),
				ExpireAtMs: ent.expireAtMs,
				TTLMs:      ttlMs,
			})
		}
		sort.Slice(views, func(i, j int) bool { return views[i].Key < views[j].Key })
		return cmdResponse{views: views}

	case cmdActiveExpire:
		n := e.activeExpireCycle()
		return cmdResponse{intVal: int64(n)}

	case cmdSync:
		return cmdResponse{err: e.wal.Sync()}

	case cmdCompactStart:
		if e.compacting {
			return cmdResponse{err: ErrCompactionInProgress}
		}
		snap := make([]Record, 0, len(e.data))
		for k, ent := range e.data {
			if ent.isExpired(nowMs) {
				delete(e.data, k)
				delete(e.expiring, k)
				e.stats.ExpiredPassive++
				continue
			}
			snap = append(snap, Record{
				Op:         OpSet,
				ExpireAtMs: ent.expireAtMs,
				Key:        k,
				Value:      cloneBytes(ent.value),
			})
		}
		// Deterministic key order makes compacted WAL files reproducible in tests/demos.
		sort.Slice(snap, func(i, j int) bool { return snap[i].Key < snap[j].Key })
		e.compacting = true
		e.compactDelta = nil
		return cmdResponse{compactSnap: snap}

	case cmdCompactFinish:
		oldSize := e.wal.Size()
		deltaCount := len(e.compactDelta)
		err := e.wal.FinishAtomicSwap(req.tmpFile, req.tmpPath, e.compactDelta)
		e.compacting = false
		e.compactDelta = nil
		if err != nil {
			return cmdResponse{err: err}
		}
		e.stats.Compactions++
		e.stats.WALSizeBytes = e.wal.Size()
		return cmdResponse{
			compactResult: CompactResult{
				DeltaRecords: deltaCount,
				OldBytes:     oldSize,
				NewBytes:     e.wal.Size(),
			},
		}

	case cmdCompactAbort:
		e.compacting = false
		e.compactDelta = nil
		return cmdResponse{}

	default:
		return cmdResponse{err: fmt.Errorf("unknown command kind %d", req.kind)}
	}
}

// appendWAL appends rec to the active WAL and records it in compactDelta if an
// online compaction is currently writing its background snapshot.
func (e *Engine) appendWAL(rec Record) error {
	if err := e.wal.Append(rec); err != nil {
		return err
	}
	if e.compacting {
		// Deep copy value so later mutations cannot alias buffered delta bytes.
		rec.Value = cloneBytes(rec.Value)
		e.compactDelta = append(e.compactDelta, rec)
	}
	e.stats.WALSizeBytes = e.wal.Size()
	return nil
}

// getLiveEntry implements passive TTL expiration: if the key exists but has
// expired, it is removed immediately and an OpDel tombstone is logged.
func (e *Engine) getLiveEntry(key string, nowMs int64) (entry, bool) {
	ent, ok := e.data[key]
	if !ok {
		return entry{}, false
	}
	if ent.isExpired(nowMs) {
		delete(e.data, key)
		delete(e.expiring, key)
		e.stats.ExpiredPassive++
		_ = e.appendWAL(Record{Op: OpDel, Key: key})
		return entry{}, false
	}
	return ent, true
}

// activeExpireCycle implements Redis's probabilistic active expiration algorithm:
// sample up to 20 keys from `expiring`; if >25% are expired, run another round
// up to activeTTLMaxRounds so worst-case event-loop latency stays strictly bounded.
func (e *Engine) activeExpireCycle() int {
	if len(e.expiring) == 0 {
		return 0
	}
	nowMs := e.clock.Now().UnixMilli()
	totalExpired := 0

	for round := 0; round < activeTTLMaxRounds && len(e.expiring) > 0; round++ {
		sampled := 0
		expired := 0

		// Go intentionally randomizes map iteration starting buckets, giving us
		// O(1)-per-key random sampling with zero extra data structures.
		for k := range e.expiring {
			sampled++
			ent, ok := e.data[k]
			if !ok {
				delete(e.expiring, k)
			} else if ent.isExpired(nowMs) {
				delete(e.data, k)
				delete(e.expiring, k)
				_ = e.appendWAL(Record{Op: OpDel, Key: k})
				expired++
				totalExpired++
				e.stats.ExpiredActive++
			}
			if sampled >= activeTTLSampleSize {
				break
			}
		}

		// Stop early when <= 25% of sampled keys were expired.
		if expired*4 <= sampled {
			break
		}
	}
	return totalExpired
}

// applyReplayRecord reconstructs in-memory state from a checksum-verified WAL
// record during startup recovery. Expired records are skipped cleanly.
func (e *Engine) applyReplayRecord(rec Record, nowMs int64, expiredSkipped *int) {
	switch rec.Op {
	case OpSet:
		if rec.ExpireAtMs > 0 && nowMs >= rec.ExpireAtMs {
			// Key expired while the server was offline: remove any older value too.
			delete(e.data, rec.Key)
			delete(e.expiring, rec.Key)
			*expiredSkipped++
			return
		}
		e.data[rec.Key] = entry{value: rec.Value, expireAtMs: rec.ExpireAtMs}
		if rec.ExpireAtMs > 0 {
			e.expiring[rec.Key] = struct{}{}
		} else {
			delete(e.expiring, rec.Key)
		}

	case OpDel:
		delete(e.data, rec.Key)
		delete(e.expiring, rec.Key)

	case OpExpire:
		ent, ok := e.data[rec.Key]
		if !ok {
			return
		}
		if rec.ExpireAtMs > 0 && nowMs >= rec.ExpireAtMs {
			delete(e.data, rec.Key)
			delete(e.expiring, rec.Key)
			*expiredSkipped++
			return
		}
		ent.expireAtMs = rec.ExpireAtMs
		e.data[rec.Key] = ent
		if rec.ExpireAtMs > 0 {
			e.expiring[rec.Key] = struct{}{}
		} else {
			delete(e.expiring, rec.Key)
		}

	case OpFlush:
		clear(e.data)
		clear(e.expiring)
	}
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// matchGlob supports Redis-style simple patterns ("*", "prefix*", "*suffix", "exact").
func matchGlob(pattern, key string) bool {
	if pattern == "" || pattern == "*" {
		return true
	}
	if strings.HasPrefix(pattern, "*") && strings.HasSuffix(pattern, "*") && len(pattern) >= 2 {
		return strings.Contains(key, pattern[1:len(pattern)-1])
	}
	if strings.HasSuffix(pattern, "*") {
		return strings.HasPrefix(key, pattern[:len(pattern)-1])
	}
	if strings.HasPrefix(pattern, "*") {
		return strings.HasSuffix(key, pattern[1:])
	}
	return key == pattern
}
