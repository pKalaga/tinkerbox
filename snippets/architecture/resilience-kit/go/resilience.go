// Package resilience implements three foundational distributed-systems reliability
// primitives in zero-dependency, idiomatic Go:
//
//  1. CircuitBreaker   — Stops hammering a failing downstream service (fail fast)
//  2. Bulkhead         — Caps concurrent calls using a buffered channel semaphore
//  3. IdempotencyStore — Deduplicates retries safely & detects payload mismatches
//
// =============================================================================
// WHY PIPELINE ORDERING MATTERS
// =============================================================================
// When you compose all three layers around a downstream call (like a payment API),
// the wrapping order is just as important as each individual primitive:
//
//	Caller
//	  │
//	  ▼
//	[1. IdempotencyStore]  <-- Outermost! If we already processed this exact key,
//	  │                        replay the cached receipt immediately — even if
//	  │                        the Circuit Breaker is currently OPEN!
//	  ▼
//	[2. CircuitBreaker]    <-- Next! If the downstream is known to be broken,
//	  │                        fail fast BEFORE grabbing a scarce Bulkhead slot.
//	  ▼
//	[3. Bulkhead]          <-- Innermost! Limits how many goroutines can enter
//	  │                        the downstream simultaneously. Local rejections
//	  │                        (ErrBulkheadFull) do NOT trip the Circuit Breaker.
//	  ▼
//	Downstream Service
//
// GO-SPECIFIC CONCEPTS HIGHLIGHTED HERE:
//   - Go's time.Now() automatically embeds a monotonic clock reading, so
//     now.Sub(openedAt) is immune to NTP wall-clock jumps.
//   - A buffered channel `chan struct{}` is Go's idiomatic semaphore: sending a
//     zero-byte struct{} acquires a slot; receiving releases it in a `defer`.
//   - Sentinel & typed errors (`errors.Is` / `errors.As`) let callers branch on
//     *which* resilience layer rejected a call and read `RetryAfter` durations.
//   - An injectable `Clock func() time.Time` makes every timing test instant and
//     100% deterministic (zero flaky `time.Sleep` calls in unit tests).
package resilience

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
)

// =============================================================================
// ERRORS (SENTINEL + TYPED)
// =============================================================================
// Using standard Go sentinel errors allows callers to write:
//
//	if errors.Is(err, resilience.ErrBulkheadFull) { ... }
//
// And for CircuitOpenError, callers can ALSO inspect `RetryAfter` via errors.As:
//
//	var openErr *resilience.CircuitOpenError
//	if errors.As(err, &openErr) {
//	    // Emit HTTP 503 with Retry-After: openErr.RetryAfter
//	}

var (
	// ErrCircuitOpen is wrapped by *CircuitOpenError so both errors.Is and errors.As work.
	ErrCircuitOpen = errors.New("circuit is OPEN")

	// ErrBulkheadFull means all concurrency slots in the Bulkhead are busy.
	ErrBulkheadFull = errors.New("bulkhead saturated")

	// ErrIdempotencyInFlight means another goroutine is currently executing this exact key.
	ErrIdempotencyInFlight = errors.New("idempotency key is currently in flight")

	// ErrIdempotencyConflict means a caller reused a key with a DIFFERENT request payload.
	ErrIdempotencyConflict = errors.New("idempotency key reused with different payload")
)

// CircuitOpenError carries the exact remaining cooldown so callers can emit
// accurate HTTP `Retry-After` headers or schedule client backoff.
type CircuitOpenError struct {
	RetryAfter time.Duration
	Reason     string
}

func (e *CircuitOpenError) Error() string {
	if e.Reason != "" {
		return e.Reason
	}
	return fmt.Sprintf("Circuit is OPEN; retry after %.2fs", e.RetryAfter.Seconds())
}

// Unwrap links *CircuitOpenError to the ErrCircuitOpen sentinel for errors.Is().
func (e *CircuitOpenError) Unwrap() error {
	return ErrCircuitOpen
}

// =============================================================================
// 1. CIRCUIT BREAKER
// =============================================================================
// Mental model: an electrical circuit breaker protecting a downstream service.
//
//	CLOSED    -> Normal traffic flows. Consecutive failures are counted.
//	             Once failures hit FailureThreshold, the breaker TRIPS to OPEN.
//
//	OPEN      -> Fail fast! Calls are rejected immediately without touching the
//	             struggling downstream. After RecoveryTimeout elapses, the
//	             breaker transitions to HALF_OPEN.
//
//	HALF_OPEN -> Cautious probing! Only HalfOpenMaxCalls trial goroutines may
//	             pass through at once (preventing a "thundering herd" flood).
//	               * If HalfOpenMaxCalls probes succeed -> back to CLOSED.
//	               * If ANY probe fails -> snap straight back to OPEN.

// CircuitState represents the three states of a CircuitBreaker.
type CircuitState string

const (
	StateClosed   CircuitState = "CLOSED"
	StateOpen     CircuitState = "OPEN"
	StateHalfOpen CircuitState = "HALF_OPEN"
)

// CircuitBreakerConfig tunes a CircuitBreaker. Zero values receive sensible defaults.
type CircuitBreakerConfig struct {
	FailureThreshold int
	RecoveryTimeout  time.Duration
	HalfOpenMaxCalls int
	// Clock defaults to time.Now (which carries a monotonic clock in Go).
	// Inject a fake clock in tests to fast-forward cooldowns instantaneously.
	Clock func() time.Time
}

// CircuitBreakerSnapshot is a JSON-ready read-only view of breaker state for UIs/metrics.
type CircuitBreakerSnapshot struct {
	State               CircuitState `json:"state"`
	ConsecutiveFailures int          `json:"consecutive_failures"`
	FailureThreshold    int          `json:"failure_threshold"`
	RecoveryTimeout     float64      `json:"recovery_timeout"`
	RetryAfter          float64      `json:"retry_after"`
	HalfOpenInFlight    int          `json:"half_open_in_flight"`
	HalfOpenSuccesses   int          `json:"half_open_successes"`
	HalfOpenMaxCalls    int          `json:"half_open_max_calls"`
	TotalAllowed        int          `json:"total_allowed"`
	TotalRejected       int          `json:"total_rejected"`
	TotalTrips          int          `json:"total_trips"`
}

// CircuitBreaker is a goroutine-safe three-state circuit breaker.
type CircuitBreaker struct {
	failureThreshold int
	recoveryTimeout  time.Duration
	halfOpenMaxCalls int
	clock            func() time.Time

	mu                  sync.Mutex
	state               CircuitState
	consecutiveFailures int
	openedAt            time.Time
	hasOpenedAt         bool
	halfOpenInFlight    int
	halfOpenSuccesses   int

	totalAllowed  int
	totalRejected int
	totalTrips    int
}

// NewCircuitBreaker constructs a validated CircuitBreaker.
func NewCircuitBreaker(cfg CircuitBreakerConfig) (*CircuitBreaker, error) {
	if cfg.FailureThreshold == 0 {
		cfg.FailureThreshold = 3
	}
	if cfg.RecoveryTimeout == 0 {
		cfg.RecoveryTimeout = 5 * time.Second
	}
	if cfg.HalfOpenMaxCalls == 0 {
		cfg.HalfOpenMaxCalls = 1
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}

	if cfg.FailureThreshold < 1 {
		return nil, errors.New("failure_threshold must be >= 1")
	}
	if cfg.RecoveryTimeout <= 0 {
		return nil, errors.New("recovery_timeout must be > 0")
	}
	if cfg.HalfOpenMaxCalls < 1 {
		return nil, errors.New("half_open_max_calls must be >= 1")
	}

	return &CircuitBreaker{
		failureThreshold: cfg.FailureThreshold,
		recoveryTimeout:  cfg.RecoveryTimeout,
		halfOpenMaxCalls: cfg.HalfOpenMaxCalls,
		clock:            cfg.Clock,
		state:            StateClosed,
	}, nil
}

// maybeTransitionToHalfOpenLocked promotes OPEN -> HALF_OPEN once RecoveryTimeout elapses.
// Caller MUST hold cb.mu.
func (cb *CircuitBreaker) maybeTransitionToHalfOpenLocked(now time.Time) {
	if cb.state == StateOpen && cb.hasOpenedAt && now.Sub(cb.openedAt) >= cb.recoveryTimeout {
		cb.state = StateHalfOpen
		cb.halfOpenInFlight = 0
		cb.halfOpenSuccesses = 0
	}
}

// beforeCall decides whether a goroutine may enter the protected operation.
// Returns (isProbe=true) when the caller is executing a HALF_OPEN trial probe.
func (cb *CircuitBreaker) beforeCall() (bool, error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.clock()
	cb.maybeTransitionToHalfOpenLocked(now)

	switch cb.state {
	case StateOpen:
		remaining := max(time.Duration(0), cb.recoveryTimeout-now.Sub(cb.openedAt))
		cb.totalRejected++
		return false, &CircuitOpenError{RetryAfter: remaining}

	case StateHalfOpen:
		// Crucial thundering-herd guard: even if 50 goroutines arrive right as
		// cooldown expires, only `halfOpenMaxCalls` probes are allowed through.
		if cb.halfOpenInFlight+cb.halfOpenSuccesses >= cb.halfOpenMaxCalls {
			cb.totalRejected++
			return false, &CircuitOpenError{
				RetryAfter: 500 * time.Millisecond,
				Reason:     "Circuit is HALF_OPEN and probe budget is already full",
			}
		}
		cb.halfOpenInFlight++
		cb.totalAllowed++
		return true, nil

	default: // StateClosed
		cb.totalAllowed++
		return false, nil
	}
}

// onSuccess records a healthy outcome and closes the circuit once enough probes pass.
func (cb *CircuitBreaker) onSuccess(isProbe bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if isProbe {
		if cb.halfOpenInFlight > 0 {
			cb.halfOpenInFlight--
		}
		if cb.state == StateHalfOpen {
			cb.halfOpenSuccesses++
			if cb.halfOpenSuccesses >= cb.halfOpenMaxCalls {
				// Recovery confirmed! Return to normal CLOSED traffic.
				cb.state = StateClosed
				cb.consecutiveFailures = 0
				cb.hasOpenedAt = false
				cb.halfOpenInFlight = 0
				cb.halfOpenSuccesses = 0
			}
		}
		return
	}

	if cb.state == StateClosed {
		// Any healthy response resets the consecutive failure streak.
		cb.consecutiveFailures = 0
	}
}

// onFailure records a downstream failure and trips the circuit if the threshold is reached.
func (cb *CircuitBreaker) onFailure(isProbe bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.clock()
	if isProbe {
		if cb.halfOpenInFlight > 0 {
			cb.halfOpenInFlight--
		}
		// Any failed probe in HALF_OPEN proves downstream is still unwell -> reopen!
		if cb.state == StateHalfOpen {
			cb.tripOpenLocked(now)
		}
		return
	}

	if cb.state == StateClosed {
		cb.consecutiveFailures++
		if cb.consecutiveFailures >= cb.failureThreshold {
			cb.tripOpenLocked(now)
		}
	}
}

func (cb *CircuitBreaker) tripOpenLocked(now time.Time) {
	cb.state = StateOpen
	cb.openedAt = now
	cb.hasOpenedAt = true
	cb.halfOpenInFlight = 0
	cb.halfOpenSuccesses = 0
	cb.totalTrips++
}

// Call executes `op` guarded by the circuit breaker.
// Optional `isFailure` lets you exclude benign business/client errors (like HTTP 404
// or local Bulkhead load shedding) so they don't trip the breaker for every user.
func (cb *CircuitBreaker) Call(op func() error, isFailure func(error) bool) error {
	isProbe, err := cb.beforeCall()
	if err != nil {
		return err
	}

	// Ensure a panicking downstream cannot wedge a HALF_OPEN probe slot forever.
	completed := false
	defer func() {
		if !completed {
			cb.onFailure(isProbe)
		}
	}()

	err = op()
	completed = true

	if err != nil {
		countsAsFailure := true
		if isFailure != nil {
			countsAsFailure = isFailure(err)
		}
		if countsAsFailure {
			cb.onFailure(isProbe)
		} else {
			// Benign error (not a downstream outage): release probe slot cleanly.
			cb.onSuccess(isProbe)
		}
		return err
	}

	cb.onSuccess(isProbe)
	return nil
}

// State returns the current breaker state (evaluating cooldown expiry on read).
func (cb *CircuitBreaker) State() CircuitState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.maybeTransitionToHalfOpenLocked(cb.clock())
	return cb.state
}

// Reset restores the breaker to a clean CLOSED state.
func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.state = StateClosed
	cb.consecutiveFailures = 0
	cb.hasOpenedAt = false
	cb.halfOpenInFlight = 0
	cb.halfOpenSuccesses = 0
	cb.totalAllowed = 0
	cb.totalRejected = 0
	cb.totalTrips = 0
}

// Snapshot returns a thread-safe observability snapshot of the CircuitBreaker.
func (cb *CircuitBreaker) Snapshot() CircuitBreakerSnapshot {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.clock()
	cb.maybeTransitionToHalfOpenLocked(now)

	retryAfter := 0.0
	if cb.state == StateOpen && cb.hasOpenedAt {
		rem := cb.recoveryTimeout - now.Sub(cb.openedAt)
		if rem > 0 {
			retryAfter = roundTo(rem.Seconds(), 2)
		}
	}

	return CircuitBreakerSnapshot{
		State:               cb.state,
		ConsecutiveFailures: cb.consecutiveFailures,
		FailureThreshold:    cb.failureThreshold,
		RecoveryTimeout:     cb.recoveryTimeout.Seconds(),
		RetryAfter:          retryAfter,
		HalfOpenInFlight:    cb.halfOpenInFlight,
		HalfOpenSuccesses:   cb.halfOpenSuccesses,
		HalfOpenMaxCalls:    cb.halfOpenMaxCalls,
		TotalAllowed:        cb.totalAllowed,
		TotalRejected:       cb.totalRejected,
		TotalTrips:          cb.totalTrips,
	}
}

// =============================================================================
// 2. BULKHEAD (BUFFERED-CHANNEL CONCURRENCY ISOLATION)
// =============================================================================
// Mental model: watertight compartments in a ship's hull.
//
// Go idiom spotlight:
// Rather than importing a third-party semaphore package, a buffered channel of
// empty structs `make(chan struct{}, maxConcurrent)` gives us a zero-allocation
// counting semaphore that integrates natively with `select` and `context.Context`!
//
//   - Acquiring a slot = sending `struct{}{}` into `b.slots`
//   - Releasing a slot = receiving `<-b.slots` inside `defer` (leak-proof even on panic!)

// BulkheadSnapshot reports live concurrency occupancy and counters.
type BulkheadSnapshot struct {
	MaxConcurrent int `json:"max_concurrent"`
	Active        int `json:"active"`
	Available     int `json:"available"`
	PeakActive    int `json:"peak_active"`
	TotalAccepted int `json:"total_accepted"`
	TotalRejected int `json:"total_rejected"`
}

// Bulkhead caps how many goroutines can execute inside a compartment at once.
type Bulkhead struct {
	maxConcurrent  int
	acquireTimeout time.Duration
	// Each token in this buffered channel represents one occupied concurrency slot.
	slots chan struct{}

	mu            sync.Mutex
	active        int
	peakActive    int
	totalAccepted int
	totalRejected int
}

// NewBulkhead creates a Bulkhead allowing up to `maxConcurrent` simultaneous calls.
// If `acquireTimeout == 0`, calls fail fast immediately when all slots are busy.
func NewBulkhead(maxConcurrent int, acquireTimeout time.Duration) (*Bulkhead, error) {
	if maxConcurrent < 1 {
		return nil, errors.New("max_concurrent must be >= 1")
	}
	if acquireTimeout < 0 {
		return nil, errors.New("acquire_timeout must be >= 0")
	}
	return &Bulkhead{
		maxConcurrent:  maxConcurrent,
		acquireTimeout: acquireTimeout,
		slots:          make(chan struct{}, maxConcurrent),
	}, nil
}

// Call executes `op` inside one Bulkhead slot, honoring context cancellation and
// guaranteeing the slot is released on return or panic.
func (b *Bulkhead) Call(ctx context.Context, op func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}

	if err := b.acquire(ctx); err != nil {
		return err
	}

	// CRITICAL: `defer` runs on normal return, error return, AND panic so a slot
	// can NEVER be leaked!
	defer b.release()

	return op()
}

func (b *Bulkhead) acquire(ctx context.Context) error {
	if b.acquireTimeout == 0 {
		// Non-blocking fail-fast attempt: if `b.slots` is full, hit `default` immediately.
		select {
		case b.slots <- struct{}{}:
			b.recordAccepted()
			return nil
		default:
			b.recordRejected()
			return fmt.Errorf("%w (%d/%d slots busy)", ErrBulkheadFull, b.maxConcurrent, b.maxConcurrent)
		}
	}

	// Bounded wait: race acquiring a slot against context cancellation and timeout.
	timer := time.NewTimer(b.acquireTimeout)
	defer timer.Stop()

	select {
	case b.slots <- struct{}{}:
		b.recordAccepted()
		return nil
	case <-ctx.Done():
		b.recordRejected()
		return ctx.Err()
	case <-timer.C:
		b.recordRejected()
		return fmt.Errorf("%w (%d/%d slots busy)", ErrBulkheadFull, b.maxConcurrent, b.maxConcurrent)
	}
}

func (b *Bulkhead) release() {
	b.mu.Lock()
	b.active--
	b.mu.Unlock()
	<-b.slots
}

func (b *Bulkhead) recordAccepted() {
	b.mu.Lock()
	b.active++
	if b.active > b.peakActive {
		b.peakActive = b.active
	}
	b.totalAccepted++
	b.mu.Unlock()
}

func (b *Bulkhead) recordRejected() {
	b.mu.Lock()
	b.totalRejected++
	b.mu.Unlock()
}

// Reset clears historical counters (preserving current live `active` count).
func (b *Bulkhead) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.peakActive = b.active
	b.totalAccepted = 0
	b.totalRejected = 0
}

// Snapshot returns live slot occupancy and acceptance/rejection counters.
func (b *Bulkhead) Snapshot() BulkheadSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return BulkheadSnapshot{
		MaxConcurrent: b.maxConcurrent,
		Active:        b.active,
		Available:     b.maxConcurrent - b.active,
		PeakActive:    b.peakActive,
		TotalAccepted: b.totalAccepted,
		TotalRejected: b.totalRejected,
	}
}

// =============================================================================
// 3. IDEMPOTENCY STORE
// =============================================================================
// Mental model: a receipt book for non-idempotent writes (like charging a card).
//
// Three-phase concurrency design (notice the lock is NOT held while running `op`!):
//   Phase 1 (Lock held):   Evict expired entries; inspect key; either replay,
//                          reject conflict/in-flight, or atomically claim IN_PROGRESS.
//   Phase 2 (Lock FREE):   Execute the slow downstream operation so unrelated keys
//                          can execute in parallel without blocking each other!
//   Phase 3 (Lock held):   On success -> store COMPLETED + result + fresh TTL.
//                          On error/panic -> delete IN_PROGRESS so retries can recover!

type entryStatus string

const (
	entryInProgress entryStatus = "IN_PROGRESS"
	entryCompleted  entryStatus = "COMPLETED"
)

type idempotencyRecord struct {
	status      entryStatus
	fingerprint string
	expiresAt   time.Time
	value       any
}

// IdempotencyEntrySnapshot describes one cached key for inspection/UI tables.
type IdempotencyEntrySnapshot struct {
	Key          string  `json:"key"`
	Status       string  `json:"status"`
	Fingerprint  string  `json:"fingerprint"`
	TTLRemaining float64 `json:"ttl_remaining"`
	Value        any     `json:"value"`
}

// IdempotencySnapshot reports live store counters and active entries.
type IdempotencySnapshot struct {
	TTLSeconds     float64                    `json:"ttl_seconds"`
	ActiveKeys     int                        `json:"active_keys"`
	TotalFresh     int                        `json:"total_fresh"`
	TotalReplays   int                        `json:"total_replays"`
	TotalConflicts int                        `json:"total_conflicts"`
	Entries        []IdempotencyEntrySnapshot `json:"entries"`
}

// IdempotencyStore deduplicates retried operations by key + payload SHA-256 hash.
type IdempotencyStore struct {
	ttl   time.Duration
	clock func() time.Time

	mu             sync.Mutex
	records        map[string]*idempotencyRecord
	keyOrder       []string // Preserves deterministic display order in snapshots
	totalFresh     int
	totalReplays   int
	totalConflicts int
}

// NewIdempotencyStore constructs a thread-safe in-memory IdempotencyStore.
func NewIdempotencyStore(ttl time.Duration, clock func() time.Time) (*IdempotencyStore, error) {
	if ttl <= 0 {
		return nil, errors.New("ttl must be > 0")
	}
	if clock == nil {
		clock = time.Now
	}
	return &IdempotencyStore{
		ttl:     ttl,
		clock:   clock,
		records: make(map[string]*idempotencyRecord),
	}, nil
}

// fingerprintPayload hashes any JSON-serializable payload with SHA-256.
// Note: Go's encoding/json automatically sorts map keys deterministically!
func fingerprintPayload(payload any) string {
	b, err := json.Marshal(payload)
	if err != nil {
		b = []byte(fmt.Sprint(payload))
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8]) // 16 hex chars (64-bit prefix)
}

func (s *IdempotencyStore) evictExpiredLocked(now time.Time) {
	kept := s.keyOrder[:0]
	for _, k := range s.keyOrder {
		rec, ok := s.records[k]
		if !ok {
			continue
		}
		if rec.status == entryCompleted && !now.Before(rec.expiresAt) {
			delete(s.records, k)
			continue
		}
		kept = append(kept, k)
	}
	s.keyOrder = kept
}

// ExecuteAny runs `op` at most once per `key` within TTL.
// Returns (value, replayed, error). Prefer the typed generic helper `DoIdempotent[T]`
// when calling directly from typed Go code.
func (s *IdempotencyStore) ExecuteAny(key string, payload any, op func() (any, error)) (any, bool, error) {
	if strings.TrimSpace(key) == "" {
		return nil, false, errors.New("idempotency key must be non-empty")
	}

	fingerprint := fingerprintPayload(payload)

	// --- Phase 1: Atomically inspect or claim IN_PROGRESS under lock ---
	s.mu.Lock()
	now := s.clock()
	s.evictExpiredLocked(now)

	if existing, ok := s.records[key]; ok {
		if existing.fingerprint != fingerprint {
			s.totalConflicts++
			s.mu.Unlock()
			return nil, false, fmt.Errorf("%w: key '%s' was already used with a different payload", ErrIdempotencyConflict, key)
		}
		if existing.status == entryCompleted {
			s.totalReplays++
			val := existing.value
			s.mu.Unlock()
			return val, true, nil
		}
		// Another goroutine currently holds the IN_PROGRESS lock for this exact key.
		s.totalConflicts++
		s.mu.Unlock()
		return nil, false, fmt.Errorf("%w: key '%s' is currently in flight; retry once it settles", ErrIdempotencyInFlight, key)
	}

	s.records[key] = &idempotencyRecord{
		status:      entryInProgress,
		fingerprint: fingerprint,
		expiresAt:   now.Add(s.ttl),
	}
	s.keyOrder = append(s.keyOrder, key)
	s.mu.Unlock()

	// --- Phase 2: Run the operation OUTSIDE the lock ---
	// Defer cleanup in case `op` returns an error OR panics so the key is never stuck.
	committed := false
	defer func() {
		if !committed {
			s.mu.Lock()
			if cur, ok := s.records[key]; ok && cur.status == entryInProgress {
				delete(s.records, key)
			}
			s.mu.Unlock()
		}
	}()

	value, err := op()
	if err != nil {
		return nil, false, err
	}

	// --- Phase 3: Commit COMPLETED receipt with a fresh TTL ---
	s.mu.Lock()
	doneAt := s.clock()
	s.records[key] = &idempotencyRecord{
		status:      entryCompleted,
		fingerprint: fingerprint,
		expiresAt:   doneAt.Add(s.ttl),
		value:       value,
	}
	s.totalFresh++
	committed = true
	s.mu.Unlock()

	return value, false, nil
}

// DoIdempotent is a type-safe generic wrapper around IdempotencyStore.ExecuteAny.
func DoIdempotent[T any](store *IdempotencyStore, key string, payload any, op func() (T, error)) (T, bool, error) {
	raw, replayed, err := store.ExecuteAny(key, payload, func() (any, error) {
		return op()
	})
	if err != nil {
		var zero T
		return zero, false, err
	}
	if raw == nil {
		var zero T
		return zero, replayed, nil
	}
	return raw.(T), replayed, nil
}

// Reset clears all stored keys and counters.
func (s *IdempotencyStore) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = make(map[string]*idempotencyRecord)
	s.keyOrder = nil
	s.totalFresh = 0
	s.totalReplays = 0
	s.totalConflicts = 0
}

// Snapshot returns live entries and counters for dashboards/demos.
func (s *IdempotencyStore) Snapshot() IdempotencySnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock()
	s.evictExpiredLocked(now)

	entries := make([]IdempotencyEntrySnapshot, 0, len(s.records))
	for _, k := range s.keyOrder {
		rec, ok := s.records[k]
		if !ok {
			continue
		}
		rem := max(0.0, rec.expiresAt.Sub(now).Seconds())
		entries = append(entries, IdempotencyEntrySnapshot{
			Key:          k,
			Status:       string(rec.status),
			Fingerprint:  rec.fingerprint,
			TTLRemaining: roundTo(rem, 1),
			Value:        rec.value,
		})
	}

	return IdempotencySnapshot{
		TTLSeconds:     s.ttl.Seconds(),
		ActiveKeys:     len(entries),
		TotalFresh:     s.totalFresh,
		TotalReplays:   s.totalReplays,
		TotalConflicts: s.totalConflicts,
		Entries:        entries,
	}
}

// =============================================================================
// 4. COMPOSABLE RESILIENCE PIPELINE
// =============================================================================
// Composes IdempotencyStore (outer) -> CircuitBreaker (middle) -> Bulkhead (inner).

// TraceEvent records one request's journey through the pipeline for learning/demos.
type TraceEvent struct {
	OK           bool    `json:"ok"`
	Replayed     bool    `json:"replayed"`
	StoppedAt    string  `json:"stopped_at"`
	ErrorType    string  `json:"error_type,omitempty"`
	ErrorMessage string  `json:"error_message,omitempty"`
	DurationMS   float64 `json:"duration_ms"`
	Key          string  `json:"key,omitempty"`
	Value        any     `json:"value,omitempty"`
}

// PipelineSnapshot matches the JSON shape expected by `../demo.html`.
type PipelineSnapshot struct {
	CircuitBreaker CircuitBreakerSnapshot `json:"circuit_breaker"`
	Bulkhead       BulkheadSnapshot       `json:"bulkhead"`
	Idempotency    IdempotencySnapshot    `json:"idempotency"`
	History        []TraceEvent           `json:"history"`
}

// Pipeline wires IdempotencyStore -> CircuitBreaker -> Bulkhead with trace history.
type Pipeline struct {
	CircuitBreaker   *CircuitBreaker
	Bulkhead         *Bulkhead
	IdempotencyStore *IdempotencyStore
	clock            func() time.Time

	historyMu sync.Mutex
	history   []TraceEvent
}

// NewPipeline constructs a Pipeline from its three resilience primitives.
func NewPipeline(cb *CircuitBreaker, bh *Bulkhead, idem *IdempotencyStore, clock func() time.Time) *Pipeline {
	if clock == nil {
		clock = time.Now
	}
	return &Pipeline{
		CircuitBreaker:   cb,
		Bulkhead:         bh,
		IdempotencyStore: idem,
		clock:            clock,
	}
}

// Execute runs `op` through Idempotency -> CircuitBreaker -> Bulkhead and returns
// the typed result `T`, whether it was replayed from cache, and any error.
func Execute[T any](
	ctx context.Context,
	p *Pipeline,
	idempotencyKey string,
	payload any,
	op func(context.Context) (T, error),
) (T, bool, error) {
	started := p.clock()

	// Inner guarded call: Layer 2 (CircuitBreaker) wraps Layer 3 (Bulkhead).
	// Notice the `isFailure` filter: ErrBulkheadFull means WE shed load locally,
	// NOT that the downstream crashed — so we never trip the circuit on local load shedding!
	runGuarded := func() (any, error) {
		var result T
		err := p.CircuitBreaker.Call(
			func() error {
				return p.Bulkhead.Call(ctx, func() error {
					var innerErr error
					result, innerErr = op(ctx)
					return innerErr
				})
			},
			func(err error) bool {
				return !errors.Is(err, ErrBulkheadFull)
			},
		)
		return result, err
	}

	var (
		rawVal   any
		replayed bool
		err      error
	)

	if strings.TrimSpace(idempotencyKey) != "" {
		// Layer 1 (Idempotency) sits outermost so cached replays succeed even if
		// the Circuit Breaker is OPEN or the Bulkhead is saturated.
		rawVal, replayed, err = p.IdempotencyStore.ExecuteAny(idempotencyKey, payload, runGuarded)
	} else {
		rawVal, err = runGuarded()
	}

	durationMS := roundTo(p.clock().Sub(started).Seconds()*1000, 2)

	if err != nil {
		layer, errType := classifyError(err)
		p.recordEvent(TraceEvent{
			OK:           false,
			Replayed:     false,
			StoppedAt:    layer,
			ErrorType:    errType,
			ErrorMessage: err.Error(),
			DurationMS:   durationMS,
			Key:          idempotencyKey,
		})
		var zero T
		return zero, false, err
	}

	stoppedAt := "downstream"
	if replayed {
		stoppedAt = "idempotency"
	}
	p.recordEvent(TraceEvent{
		OK:         true,
		Replayed:   replayed,
		StoppedAt:  stoppedAt,
		DurationMS: durationMS,
		Key:        idempotencyKey,
		Value:      rawVal,
	})

	if rawVal == nil {
		var zero T
		return zero, replayed, nil
	}
	return rawVal.(T), replayed, nil
}

// classifyError maps Go errors to the layer name & friendly error name used by demo.html.
func classifyError(err error) (layer string, errorType string) {
	switch {
	case errors.Is(err, ErrIdempotencyConflict):
		return "idempotency", "IdempotencyConflictError"
	case errors.Is(err, ErrIdempotencyInFlight):
		return "idempotency", "IdempotencyInFlightError"
	case errors.Is(err, ErrCircuitOpen):
		return "circuit_breaker", "CircuitOpenError"
	case errors.Is(err, ErrBulkheadFull):
		return "bulkhead", "BulkheadFullError"
	default:
		return "downstream", "DownstreamError"
	}
}

func (p *Pipeline) recordEvent(ev TraceEvent) {
	p.historyMu.Lock()
	defer p.historyMu.Unlock()
	// Prepend newest event first and cap history at 30 items.
	p.history = append([]TraceEvent{ev}, p.history...)
	if len(p.history) > 30 {
		p.history = p.history[:30]
	}
}

// Reset resets all three resilience primitives and clears the trace log.
func (p *Pipeline) Reset() {
	p.CircuitBreaker.Reset()
	p.Bulkhead.Reset()
	p.IdempotencyStore.Reset()
	p.historyMu.Lock()
	p.history = nil
	p.historyMu.Unlock()
}

// Snapshot returns a unified JSON-friendly view of all layers and recent traces.
func (p *Pipeline) Snapshot() PipelineSnapshot {
	p.historyMu.Lock()
	historyCopy := make([]TraceEvent, len(p.history))
	copy(historyCopy, p.history)
	p.historyMu.Unlock()

	return PipelineSnapshot{
		CircuitBreaker: p.CircuitBreaker.Snapshot(),
		Bulkhead:       p.Bulkhead.Snapshot(),
		Idempotency:    p.IdempotencyStore.Snapshot(),
		History:        historyCopy,
	}
}

func roundTo(val float64, places int) float64 {
	factor := math.Pow(10, float64(places))
	return math.Round(val*factor) / factor
}
