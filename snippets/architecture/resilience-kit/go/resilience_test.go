package resilience_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	resilience "github.com/pKalaga/tinkerbox/snippets/architecture/resilience-kit/go"
)

// fakeClock lets tests fast-forward time instantaneously without flaky time.Sleep calls.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestCircuitBreakerFullLifecycle(t *testing.T) {
	clock := newFakeClock()
	cb, err := resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
		FailureThreshold: 2,
		RecoveryTimeout:  5 * time.Second,
		HalfOpenMaxCalls: 1,
		Clock:            clock.Now,
	})
	if err != nil {
		t.Fatalf("unexpected constructor error: %v", err)
	}

	// Starts CLOSED and allows healthy calls.
	if cb.State() != resilience.StateClosed {
		t.Fatalf("expected CLOSED, got %s", cb.State())
	}
	if err := cb.Call(func() error { return nil }, nil); err != nil {
		t.Fatalf("expected healthy call to succeed, got %v", err)
	}

	// Two consecutive failures trip the circuit to OPEN.
	boom := errors.New("upstream 503")
	for range 2 {
		if err := cb.Call(func() error { return boom }, nil); !errors.Is(err, boom) {
			t.Fatalf("expected boom error, got %v", err)
		}
	}
	if cb.State() != resilience.StateOpen {
		t.Fatalf("expected OPEN after 2 failures, got %s", cb.State())
	}

	// While OPEN, calls fail fast WITHOUT invoking downstream.
	called := false
	err = cb.Call(func() error {
		called = true
		return nil
	}, nil)
	if called {
		t.Fatal("downstream should NOT have been called while circuit is OPEN")
	}
	var openErr *resilience.CircuitOpenError
	if !errors.Is(err, resilience.ErrCircuitOpen) || !errors.As(err, &openErr) {
		t.Fatalf("expected CircuitOpenError, got %v", err)
	}
	if openErr.RetryAfter != 5*time.Second {
		t.Fatalf("expected 5s retry_after, got %v", openErr.RetryAfter)
	}

	// Fast-forward past cooldown -> transitions to HALF_OPEN.
	clock.Advance(5 * time.Second)
	if cb.State() != resilience.StateHalfOpen {
		t.Fatalf("expected HALF_OPEN after cooldown, got %s", cb.State())
	}

	// A single successful trial probe closes the circuit again.
	if err := cb.Call(func() error { return nil }, nil); err != nil {
		t.Fatalf("expected probe to succeed, got %v", err)
	}
	if cb.State() != resilience.StateClosed {
		t.Fatalf("expected CLOSED after healthy probe, got %s", cb.State())
	}
}

func TestCircuitBreakerFailedHalfOpenProbeReopens(t *testing.T) {
	clock := newFakeClock()
	cb, _ := resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
		FailureThreshold: 1,
		RecoveryTimeout:  4 * time.Second,
		Clock:            clock.Now,
	})

	down := errors.New("still down")
	_ = cb.Call(func() error { return down }, nil)
	if cb.State() != resilience.StateOpen {
		t.Fatalf("expected OPEN, got %s", cb.State())
	}

	clock.Advance(4 * time.Second)
	if cb.State() != resilience.StateHalfOpen {
		t.Fatalf("expected HALF_OPEN, got %s", cb.State())
	}

	// Failed probe immediately snaps back to OPEN with a fresh 4s cooldown.
	_ = cb.Call(func() error { return down }, nil)
	if cb.State() != resilience.StateOpen {
		t.Fatalf("expected OPEN after failed probe, got %s", cb.State())
	}
	if snap := cb.Snapshot(); snap.RetryAfter != 4.0 {
		t.Fatalf("expected fresh 4.0s retry_after, got %.2f", snap.RetryAfter)
	}
}

func TestCircuitBreakerHalfOpenPreventsThunderingHerd(t *testing.T) {
	clock := newFakeClock()
	cb, _ := resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
		FailureThreshold: 1,
		RecoveryTimeout:  2 * time.Second,
		HalfOpenMaxCalls: 1,
		Clock:            clock.Now,
	})

	_ = cb.Call(func() error { return errors.New("outage") }, nil)
	clock.Advance(2 * time.Second)

	probeEntered := make(chan struct{})
	releaseProbe := make(chan struct{})
	probeDone := make(chan error, 1)

	go func() {
		probeDone <- cb.Call(func() error {
			close(probeEntered)
			<-releaseProbe
			return nil
		}, nil)
	}()

	<-probeEntered

	// While the 1 permitted probe is in flight, a 2nd concurrent goroutine MUST fail fast.
	if err := cb.Call(func() error { return nil }, nil); !errors.Is(err, resilience.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen during in-flight probe, got %v", err)
	}

	close(releaseProbe)
	if err := <-probeDone; err != nil {
		t.Fatalf("expected probe to succeed, got %v", err)
	}
	if cb.State() != resilience.StateClosed {
		t.Fatalf("expected CLOSED after probe succeeded, got %s", cb.State())
	}
}

func TestCircuitBreakerIgnoresBenignBusinessErrors(t *testing.T) {
	cb, _ := resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
		FailureThreshold: 1,
		RecoveryTimeout:  5 * time.Second,
	})
	errNotFound := errors.New("404 user not found")

	err := cb.Call(
		func() error { return errNotFound },
		func(e error) bool { return !errors.Is(e, errNotFound) },
	)
	if !errors.Is(err, errNotFound) {
		t.Fatalf("expected errNotFound, got %v", err)
	}
	if cb.State() != resilience.StateClosed {
		t.Fatalf("benign 404 should not trip breaker; state=%s", cb.State())
	}
}

func TestBulkheadCapsConcurrencyAndReleasesOnError(t *testing.T) {
	bh, err := resilience.NewBulkhead(2, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	var wg sync.WaitGroup

	// Occupy both Bulkhead slots with two goroutines.
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = bh.Call(context.Background(), func() error {
				entered <- struct{}{}
				<-release
				return nil
			})
		}()
	}

	<-entered
	<-entered

	if snap := bh.Snapshot(); snap.Active != 2 || snap.Available != 0 {
		t.Fatalf("expected 2 active / 0 available, got %+v", snap)
	}

	// 3rd concurrent caller must fail fast with ErrBulkheadFull.
	if err := bh.Call(context.Background(), func() error { return nil }); !errors.Is(err, resilience.ErrBulkheadFull) {
		t.Fatalf("expected ErrBulkheadFull, got %v", err)
	}

	close(release)
	wg.Wait()

	// An error inside op() must still release the slot cleanly.
	_ = bh.Call(context.Background(), func() error { return errors.New("crash") })
	if snap := bh.Snapshot(); snap.Active != 0 || snap.Available != 2 || snap.TotalRejected != 1 {
		t.Fatalf("unexpected bulkhead snapshot after cleanup: %+v", snap)
	}
}

func TestBulkheadHonorsContextCancellation(t *testing.T) {
	bh, _ := resilience.NewBulkhead(1, 5*time.Second)
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)
		_ = bh.Call(context.Background(), func() error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Already canceled before waiting for a slot.

	if err := bh.Call(ctx, func() error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	close(release)
	<-done
}

func TestIdempotencyStoreReplayTTLandConflict(t *testing.T) {
	clock := newFakeClock()
	store, _ := resilience.NewIdempotencyStore(10*time.Second, clock.Now)
	calls := 0

	charge := func() (string, error) {
		calls++
		return "receipt-ok", nil
	}

	val1, replayed1, err := resilience.DoIdempotent(store, "order-1", map[string]int{"amt": 50}, charge)
	if err != nil || replayed1 || val1 != "receipt-ok" {
		t.Fatalf("unexpected first run: val=%q replayed=%v err=%v", val1, replayed1, err)
	}

	val2, replayed2, err := resilience.DoIdempotent(store, "order-1", map[string]int{"amt": 50}, charge)
	if err != nil || !replayed2 || val2 != "receipt-ok" || calls != 1 {
		t.Fatalf("expected cached replay with calls=1, got val=%q replayed=%v calls=%d err=%v", val2, replayed2, calls, err)
	}

	// Reusing the same key with a DIFFERENT payload must raise ErrIdempotencyConflict.
	_, _, err = resilience.DoIdempotent(store, "order-1", map[string]int{"amt": 99}, charge)
	if !errors.Is(err, resilience.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}

	// After TTL expires, the key executes fresh again.
	clock.Advance(10 * time.Second)
	_, replayed3, err := resilience.DoIdempotent(store, "order-1", map[string]int{"amt": 50}, charge)
	if err != nil || replayed3 || calls != 2 {
		t.Fatalf("expected fresh execution after TTL expiry, got replayed=%v calls=%d err=%v", replayed3, calls, err)
	}
}

func TestIdempotencyStoreInFlightAndFailureCleanup(t *testing.T) {
	store, _ := resilience.NewIdempotencyStore(30*time.Second, nil)
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)

	go func() {
		_, _, err := resilience.DoIdempotent(store, "k-race", 1, func() (string, error) {
			close(started)
			<-release
			return "committed", nil
		})
		done <- err
	}()
	<-started

	// Concurrent duplicate with same key must get ErrIdempotencyInFlight.
	_, _, err := resilience.DoIdempotent(store, "k-race", 1, func() (string, error) {
		return "dup", nil
	})
	if !errors.Is(err, resilience.ErrIdempotencyInFlight) {
		t.Fatalf("expected ErrIdempotencyInFlight, got %v", err)
	}

	close(release)
	if err := <-done; err != nil {
		t.Fatalf("expected first goroutine to commit, got %v", err)
	}

	// Failed operation must clear its IN_PROGRESS claim so a retry succeeds.
	_, _, err = resilience.DoIdempotent(store, "k-retry", 2, func() (string, error) {
		return "", errors.New("transient error")
	})
	if err == nil {
		t.Fatal("expected error")
	}
	val, replayed, err := resilience.DoIdempotent(store, "k-retry", 2, func() (string, error) {
		return "recovered", nil
	})
	if err != nil || replayed || val != "recovered" {
		t.Fatalf("expected retry to succeed cleanly, got val=%q replayed=%v err=%v", val, replayed, err)
	}
}

func TestPipelineOrderingReplaysCachedKeyEvenWhenCircuitOpen(t *testing.T) {
	clock := newFakeClock()
	cb, _ := resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
		FailureThreshold: 1,
		RecoveryTimeout:  10 * time.Second,
		Clock:            clock.Now,
	})
	bh, _ := resilience.NewBulkhead(1, 0)
	idem, _ := resilience.NewIdempotencyStore(60*time.Second, clock.Now)
	p := resilience.NewPipeline(cb, bh, idem, clock.Now)

	// 1. Succeed once and cache under 'pay-1'.
	val, replayed, err := resilience.Execute(context.Background(), p, "pay-1", map[string]int{"amt": 10}, func(context.Context) (string, error) {
		return "receipt-1", nil
	})
	if err != nil || replayed || val != "receipt-1" {
		t.Fatalf("expected fresh receipt-1, got val=%q replayed=%v err=%v", val, replayed, err)
	}

	// 2. Trip the circuit breaker to OPEN via a downstream failure on another key.
	_, _, err = resilience.Execute(context.Background(), p, "pay-2", nil, func(context.Context) (string, error) {
		return "", errors.New("503")
	})
	if err == nil || p.CircuitBreaker.State() != resilience.StateOpen {
		t.Fatalf("expected circuit OPEN, got err=%v state=%s", err, p.CircuitBreaker.State())
	}

	// 3. Replay 'pay-1' -> STILL SUCCEEDS from Layer 1 cache even while circuit is OPEN!
	val, replayed, err = resilience.Execute(context.Background(), p, "pay-1", map[string]int{"amt": 10}, func(context.Context) (string, error) {
		return "should-not-run", nil
	})
	if err != nil || !replayed || val != "receipt-1" {
		t.Fatalf("expected cached replay while OPEN, got val=%q replayed=%v err=%v", val, replayed, err)
	}

	// 4. Brand-new key 'pay-3' fails fast at Circuit Breaker without touching Bulkhead.
	beforeBulkhead := p.Bulkhead.Snapshot().TotalAccepted
	_, _, err = resilience.Execute(context.Background(), p, "pay-3", nil, func(context.Context) (string, error) {
		return "blocked", nil
	})
	if !errors.Is(err, resilience.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}
	if p.Bulkhead.Snapshot().TotalAccepted != beforeBulkhead {
		t.Fatal("Bulkhead should NOT be consumed when Circuit Breaker is OPEN")
	}
}

func TestPipelineLocalBulkheadRejectionDoesNotTripCircuitBreaker(t *testing.T) {
	clock := newFakeClock()
	cb, _ := resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
		FailureThreshold: 1,
		RecoveryTimeout:  10 * time.Second,
		Clock:            clock.Now,
	})
	bh, _ := resilience.NewBulkhead(1, 0)
	idem, _ := resilience.NewIdempotencyStore(60*time.Second, clock.Now)
	p := resilience.NewPipeline(cb, bh, idem, clock.Now)

	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)
		_, _, _ = resilience.Execute(context.Background(), p, "slow-1", nil, func(context.Context) (string, error) {
			close(entered)
			<-release
			return "slow-ok", nil
		})
	}()
	<-entered

	// Second concurrent call hits ErrBulkheadFull — Circuit Breaker MUST stay CLOSED!
	_, _, err := resilience.Execute(context.Background(), p, "slow-2", nil, func(context.Context) (string, error) {
		return "second", nil
	})
	if !errors.Is(err, resilience.ErrBulkheadFull) {
		t.Fatalf("expected ErrBulkheadFull, got %v", err)
	}
	if p.CircuitBreaker.State() != resilience.StateClosed {
		t.Fatalf("local load shedding must NOT trip Circuit Breaker; got %s", p.CircuitBreaker.State())
	}

	close(release)
	<-done
}
