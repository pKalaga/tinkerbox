package miniredis

import (
	"sync"
	"time"
)

// Clock abstracts wall-clock time so TTL expiration and crash-recovery tests
// run deterministically in microseconds without flaky time.Sleep calls.
type Clock interface {
	Now() time.Time
}

// RealClock delegates directly to the operating system clock.
type RealClock struct{}

// Now returns the current system time in UTC.
func (RealClock) Now() time.Time {
	return time.Now().UTC()
}

// FakeClock is a thread-safe manual clock for deterministic unit and
// crash-recovery tests (for example, simulating 5 minutes of server downtime
// between Close and Open to verify expired keys never resurrect on WAL replay).
type FakeClock struct {
	mu  sync.RWMutex
	now time.Time
}

// NewFakeClock initializes a FakeClock pinned to start.
func NewFakeClock(start time.Time) *FakeClock {
	return &FakeClock{now: start.UTC()}
}

// Now returns the fake clock's current timestamp.
func (c *FakeClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

// Advance moves the fake clock forward by d.
func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// Set moves the fake clock to an exact timestamp.
func (c *FakeClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t.UTC()
}
