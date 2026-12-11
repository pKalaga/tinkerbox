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

// DefaultMaxCaptureBytes limits retained command output to 16 MiB.
const DefaultMaxCaptureBytes = 16 << 20

// boundedBuffer retains a limited prefix and counts discarded bytes.
// Writes still report success so capture limits do not block the child process.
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

// RunCommand captures combined stdout and stderr, then compresses the result.
// It returns a child's nonzero exit status in Result.ExitCode, not as an error.
// Start failures return an error; signal termination can produce ExitCode -1.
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

// CompressReader compresses up to maxReadBytes, reading one extra byte to detect truncation.
// It does not drain the reader after the limit. Nonpositive limits select 16 MiB.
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
