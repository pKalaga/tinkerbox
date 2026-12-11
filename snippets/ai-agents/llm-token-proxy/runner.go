package tokenproxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
)

// DefaultMaxCaptureBytes bounds in-memory capture at 16 MiB so a runaway
// subprocess (such as `yes` or an infinite log loop) can never OOM the proxy.
const DefaultMaxCaptureBytes = 16 << 20

// boundedBuffer is a goroutine-safe bytes.Buffer that stops accepting writes
// once it reaches `limit` bytes, while still draining the pipe so the child
// process never blocks on a full OS pipe buffer (SIGPIPE / deadlock).
type boundedBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	limit     int
	truncated int
}

func newBoundedBuffer(limit int) *boundedBuffer {
	if limit <= 0 {
		limit = DefaultMaxCaptureBytes
	}
	return &boundedBuffer{limit: limit}
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	remaining := b.limit - b.buf.Len()
	if remaining <= 0 {
		b.truncated += len(p)
		return len(p), nil
	}
	if len(p) <= remaining {
		b.buf.Write(p)
		return len(p), nil
	}
	b.buf.Write(p[:remaining])
	b.truncated += len(p) - remaining
	return len(p), nil
}

func (b *boundedBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.buf.Bytes()
	if b.truncated > 0 {
		notice := fmt.Sprintf("\n[snip: raw capture capped at %d bytes; dropped %d trailing bytes]\n",
			b.limit, b.truncated)
		out = append(out, notice...)
	}
	return out
}

// RunCommand executes a subprocess, captures stdout and stderr in chronological
// order without pipe deadlocks, preserves the exact child exit code, and runs
// the compression pipeline on the captured output.
//
// INVARIANT: A non-zero exit code from the child command is NOT treated as an
// execution failure of RunCommand—it is returned cleanly in Result.ExitCode so
// the CLI wrapper can exit with the exact same status code.
func RunCommand(ctx context.Context, name string, args []string, opts Options) (Result, error) {
	if strings.TrimSpace(name) == "" {
		return Result{}, errors.New("command name must not be empty")
	}

	cmd := exec.CommandContext(ctx, name, args...)
	capture := newBoundedBuffer(DefaultMaxCaptureBytes)
	cmd.Stdout = capture
	cmd.Stderr = capture

	runErr := cmd.Run()

	exitCode := 0
	if runErr != nil {
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			// Command failed to start (e.g., binary not found or context canceled).
			return Result{}, runErr
		}
	}

	if opts.CommandHint == "" {
		if len(args) > 0 {
			opts.CommandHint = name + " " + strings.Join(args, " ")
		} else {
			opts.CommandHint = name
		}
	}
	opts.ExitCode = exitCode

	return CompressBytes(capture.Bytes(), opts), nil
}

// CompressReader reads up to maxReadBytes from r (such as os.Stdin in pipe
// mode) and passes the bytes through CompressBytes.
func CompressReader(r io.Reader, maxReadBytes int64, opts Options) (Result, error) {
	if maxReadBytes <= 0 {
		maxReadBytes = DefaultMaxCaptureBytes
	}
	limited := io.LimitReader(r, maxReadBytes+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return Result{}, err
	}
	if int64(len(raw)) > maxReadBytes {
		raw = append(raw[:maxReadBytes],
			[]byte(fmt.Sprintf("\n[snip: stdin capture capped at %d bytes]\n", maxReadBytes))...)
	}
	return CompressBytes(raw, opts), nil
}
