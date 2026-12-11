package tokenproxy

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestSanitizeTerminalBytes_ANSI_OSC_ProgressBars_UTF8(t *testing.T) {
	// Combines CSI colors, OSC 8 clickable hyperlink (BEL and ST forms),
	// bare \r progress-bar overwrites, Windows \r\n, backspace spinner, and UTF-8.
	raw := "" +
		"\x1b[32mBuilding\x1b[0m...\r\n" +
		"Downloading [===>      ] 30%\r" +
		"Downloading [======>   ] 60%\r" +
		"Downloading [==========] 100%\n" +
		"Docs: \x1b]8;;https://example.com\x07API Guide\x1b]8;;\x07\n" +
		"Link2: \x1b]8;;https://go.dev\x1b\\Go\x1b]8;;\x1b\\\n" +
		"abc\bd ✓ 日本語\n"

	clean, removed := SanitizeTerminalBytes([]byte(raw))
	got := string(clean)

	if removed <= 0 {
		t.Fatalf("expected removed bytes > 0, got %d", removed)
	}
	if strings.Contains(got, "\x1b") {
		t.Fatalf("ANSI escape leaked into sanitized output: %q", got)
	}
	if strings.Contains(got, "30%") || strings.Contains(got, "60%") {
		t.Fatalf("superseded \\r progress frames should collapse, got:\n%s", got)
	}
	for _, want := range []string{
		"Building...",
		"Downloading [==========] 100%",
		"Docs: API Guide",
		"Link2: Go",
		"abd ✓ 日本語",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing expected sanitized line %q in:\n%s", want, got)
		}
	}
}

func TestSplitLinesBounded_TruncatesGiantLineSafelyUTF8(t *testing.T) {
	// Exceeds bufio.Scanner's 64 KiB limit with multi-byte UTF-8 characters
	// to prove our bounded splitter never panics and never corrupts UTF-8.
	giant := "START_" + strings.Repeat("🚀αβγ", 12000) + "_END"
	lines, truncated := SplitLinesBounded([]byte(giant+"\nshort line\n"), 256)

	if truncated != 1 {
		t.Fatalf("expected 1 truncated line, got %d", truncated)
	}
	if len(lines) != 2 {
		t.Fatalf("expected 2 lines, got %d", len(lines))
	}
	if !utf8.ValidString(lines[0]) {
		t.Fatalf("truncated line contains invalid UTF-8")
	}
	if !strings.HasPrefix(lines[0], "START_") || !strings.HasSuffix(lines[0], "_END") {
		t.Fatalf("expected head and tail preserved, got: %q", lines[0])
	}
	if !strings.Contains(lines[0], "[truncated ") {
		t.Fatalf("expected truncation marker in line: %q", lines[0])
	}
}

func TestEstimateTokens_CodeVsProseCalibration(t *testing.T) {
	prose := "The quick brown fox jumps over the lazy dog across the quiet meadow."
	code := `{"id":"550e8400","ok":false,"err":"CircuitOpenError(retry_after=15.0)"}`

	proseTokens := EstimateTokens(prose)
	codeTokens := EstimateTokens(code)

	if proseTokens < 10 || proseTokens > 25 {
		t.Fatalf("unexpected prose token estimate %d for %q", proseTokens, prose)
	}
	// Punctuation-dense JSON should cost noticeably more tokens than English
	// prose of almost identical byte length.
	if codeTokens <= proseTokens {
		t.Fatalf("expected punctuation-dense code (%d tokens) > English prose (%d tokens)", codeTokens, proseTokens)
	}
}

func TestNormalizeTemplate_MasksVolatileFields(t *testing.T) {
	a := "2026-12-11T10:15:32.123Z WARN retry req=550e8400-e29b-41d4-a716-446655440000 ip=10.0.4.21:8080 latency=12.4ms hash=0xc0001a2000 attempt=1"
	b := "2026-12-11T10:15:35.999Z WARN retry req=123e4567-e89b-12d3-a456-426614174000 ip=10.0.9.88:9090 latency=84.2ms hash=0xdeadbeef01 attempt=2"

	ta := NormalizeTemplate(a)
	tb := NormalizeTemplate(b)
	if ta != tb {
		t.Fatalf("expected matching templates:\n  A: %s\n  B: %s", ta, tb)
	}
	for _, placeholder := range []string{"<TS>", "<UUID>", "<IP>", "<DUR>", "<HEX>", "<NUM>"} {
		if !strings.Contains(ta, placeholder) {
			t.Errorf("expected placeholder %s in template %q", placeholder, ta)
		}
	}
}

func TestCompress_TestMode_FoldsPassingPreservesFailureAndIgnoresBenignErrorName(t *testing.T) {
	var raw strings.Builder
	for i := 1; i <= 60; i++ {
		fmt.Fprintf(&raw, "=== RUN   TestHandleErrorCase%02d\n", i)
		fmt.Fprintf(&raw, "--- PASS: TestHandleErrorCase%02d (0.00s)\n", i)
	}
	raw.WriteString("=== RUN   TestPaymentIdempotency\n")
	raw.WriteString("    payment_test.go:88: expected receipt TX-0001, got TX-0002\n")
	raw.WriteString("--- FAIL: TestPaymentIdempotency (0.02s)\n")
	raw.WriteString("FAIL\tgithub.com/pKalaga/tinkerbox/pay\t0.142s\n")

	res := CompressString(raw.String(), Options{
		Mode:      ModeAuto,
		MaxTokens: 400,
		ExitCode:  1,
	})

	if res.DetectedMode != ModeTest {
		t.Fatalf("expected auto-detected ModeTest, got %s", res.DetectedMode)
	}
	if res.Metrics.ModeLinesFolded < 100 {
		t.Fatalf("expected >= 100 passing chatter lines folded, got %d", res.Metrics.ModeLinesFolded)
	}
	if strings.Contains(res.Output, "TestHandleErrorCase01") {
		t.Fatalf("passing test with 'Error' in its name should have been folded:\n%s", res.Output)
	}
	for _, mustKeep := range []string{
		"payment_test.go:88: expected receipt TX-0001, got TX-0002",
		"--- FAIL: TestPaymentIdempotency (0.02s)",
		"FAIL\tgithub.com/pKalaga/tinkerbox/pay",
	} {
		if !strings.Contains(res.Output, mustKeep) {
			t.Fatalf("critical failure line %q was lost:\n%s", mustKeep, res.Output)
		}
	}
	if res.Metrics.SavedPercent < 60 {
		t.Fatalf("expected >= 60%% token savings on noisy test output, got %.1f%%", res.Metrics.SavedPercent)
	}
}

func TestCompress_GitMode_StripsHintsKeepsDiffHunks(t *testing.T) {
	raw := `On branch main
Changes not staged for commit:
  (use "git add <file>..." to update what will be committed)
  (use "git restore <file>..." to discard changes in working directory)
	modified:   resilience.go

diff --git a/resilience.go b/resilience.go
index 1234567..89abcde 100644
--- a/resilience.go
+++ b/resilience.go
@@ -10,3 +10,4 @@ func Allow() bool {
-	return false
+	return true
`
	res := CompressString(raw, Options{Mode: ModeAuto, MaxTokens: 500})
	if res.DetectedMode != ModeGit {
		t.Fatalf("expected ModeGit, got %s", res.DetectedMode)
	}
	if strings.Contains(res.Output, `use "git add`) || strings.Contains(res.Output, "index 1234567") {
		t.Fatalf("git hints or index line leaked:\n%s", res.Output)
	}
	if !strings.Contains(res.Output, "+	return true") || !strings.Contains(res.Output, "@@ -10,3 +10,4 @@") {
		t.Fatalf("diff hunk missing:\n%s", res.Output)
	}
}

func TestCompress_PriorityBudget_PreservesMiddleFailureAnchor(t *testing.T) {
	// Place a single compiler error in the exact middle of 200 distinct
	// low-signal info lines and enforce a tight token budget.
	var raw strings.Builder
	for i := 1; i <= 100; i++ {
		fmt.Fprintf(&raw, "step-%03d: loading module_%03d configuration\n", i, i)
	}
	raw.WriteString("pkg/router/handler.go:214:9: undefined: NewBulkhead\n")
	for i := 101; i <= 200; i++ {
		fmt.Fprintf(&raw, "step-%03d: finalizing artifact_%03d\n", i, i)
	}

	res := CompressString(raw.String(), Options{
		Mode:           ModeGeneric,
		MaxTokens:      180,
		DedupThreshold: 1000, // Disable dedup to test pure 3-zone budgeter.
		ContextLines:   1,
	})

	if !strings.Contains(res.Output, "pkg/router/handler.go:214:9: undefined: NewBulkhead") {
		t.Fatalf("middle compiler diagnostic was dropped by budgeter:\n%s", res.Output)
	}
	if !strings.Contains(res.Output, "... [omitted ") {
		t.Fatalf("expected explicit omission marker:\n%s", res.Output)
	}
	if res.Metrics.FinalTokens > 230 {
		t.Fatalf("output significantly exceeded budget: got %d tokens", res.Metrics.FinalTokens)
	}
}

func TestCompress_Dedup_FoldsContiguousAndInterleavedNoise(t *testing.T) {
	var raw strings.Builder
	for i := 0; i < 40; i++ {
		fmt.Fprintf(&raw, "2026-12-11T10:00:%02dZ WARN retrying upstream ip=10.0.0.%d latency=%d.2ms\n", i%60, i+1, i+10)
	}
	raw.WriteString("ERROR circuit tripped to OPEN after 40 failures\n")
	for i := 0; i < 12; i++ {
		fmt.Fprintf(&raw, "2026-12-11T10:01:%02dZ INFO healthcheck probe_a id=0xabcdef%02d\n", i, i)
		fmt.Fprintf(&raw, "2026-12-11T10:01:%02dZ INFO healthcheck probe_b id=0x123456%02d\n", i, i)
	}

	res := CompressString(raw.String(), Options{
		Mode:           ModeGeneric,
		MaxTokens:      1000,
		DedupThreshold: 3,
	})

	if res.Metrics.DedupLinesFolded < 50 {
		t.Fatalf("expected >= 50 folded repetitive lines, got %d", res.Metrics.DedupLinesFolded)
	}
	if !strings.Contains(res.Output, "ERROR circuit tripped to OPEN after 40 failures") {
		t.Fatalf("pinned ERROR line was folded or lost:\n%s", res.Output)
	}
}

func TestCompress_RawLogSpillover_ExactBytesOnDisk(t *testing.T) {
	dir := t.TempDir()
	raw := []byte(strings.Repeat("2026-12-11T10:00:00Z INFO heartbeat ok=1\n", 40))

	res := CompressBytes(raw, Options{
		Mode:      ModeGeneric,
		MaxTokens: 300,
		RawLogDir: dir,
	})

	if res.RawLogPath == "" {
		t.Fatalf("expected RawLogPath to be populated when output compressed")
	}
	saved, err := os.ReadFile(res.RawLogPath)
	if err != nil {
		t.Fatalf("failed reading spilled raw log: %v", err)
	}
	if !bytes.Equal(saved, raw) {
		t.Fatalf("spilled raw log did not match original bytes exactly")
	}
	if !strings.Contains(res.Output, res.RawLogPath) {
		t.Fatalf("expected footer to cite raw log path %q:\n%s", res.RawLogPath, res.Output)
	}
}

func TestRunCommand_PreservesExactExitCodeAndCapturesOutput(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell test uses /bin/sh")
	}
	res, err := RunCommand(context.Background(), "sh", []string{
		"-c",
		`i=1; while [ $i -le 20 ]; do echo "INFO downloading layer $i"; i=$((i+1)); done; echo "ERROR: compilation failed at main.go:42:3" >&2; exit 7`,
	}, Options{
		Mode:      ModeGeneric,
		MaxTokens: 300,
	})
	if err != nil {
		t.Fatalf("RunCommand returned unexpected error: %v", err)
	}
	if res.ExitCode != 7 {
		t.Fatalf("expected preserved exit code 7, got %d", res.ExitCode)
	}
	if !strings.Contains(res.Output, "ERROR: compilation failed at main.go:42:3") {
		t.Fatalf("stderr error missing from compressed output:\n%s", res.Output)
	}
}

func TestCompressReader_CapsRunawayStream(t *testing.T) {
	huge := bytes.NewReader(bytes.Repeat([]byte("INFO noisy line 123\n"), 200))
	res, err := CompressReader(huge, 512, Options{Mode: ModeGeneric, MaxTokens: 300})
	if err != nil {
		t.Fatalf("CompressReader error: %v", err)
	}
	if !strings.Contains(res.Output, "stdin capture capped") {
		t.Fatalf("expected capture cap notice:\n%s", res.Output)
	}
}

// ============================================================================
// PERFORMANCE BENCHMARKS (RUN WITH: go test -bench=. -benchmem)
// ============================================================================

func BenchmarkSanitizeTerminalBytes(b *testing.B) {
	line := "\x1b[33mDownloading\x1b[0m [====>    ] 45%\r\x1b[32mDownloaded\x1b[0m pkg-1.2.3 (12.4ms)\n"
	raw := []byte(strings.Repeat(line, 2000))
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = SanitizeTerminalBytes(raw)
	}
}

func BenchmarkEstimateTokens(b *testing.B) {
	sample := strings.Repeat(`{"ts":"2026-12-11T10:15:32Z","level":"WARN","msg":"retry","latency_ms":14.2}`+"\n", 500)
	b.SetBytes(int64(len(sample)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = EstimateTokens(sample)
	}
}

func BenchmarkCompressLargeTestLog(b *testing.B) {
	var raw strings.Builder
	for i := 0; i < 1000; i++ {
		fmt.Fprintf(&raw, "\x1b[36m=== RUN\x1b[0m   TestServiceScenario%04d\n", i)
		fmt.Fprintf(&raw, "\x1b[32m--- PASS:\x1b[0m TestServiceScenario%04d (0.01s)\n", i)
	}
	raw.WriteString("--- FAIL: TestCriticalCheckout (0.04s)\n")
	raw.WriteString("    checkout_test.go:118: expected 200 OK, got 503 CircuitOpenError\n")
	raw.WriteString("FAIL\tgithub.com/pKalaga/tinkerbox/shop\t1.24s\n")
	payload := []byte(raw.String())

	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = CompressBytes(payload, Options{Mode: ModeAuto, MaxTokens: 1200})
	}
}
