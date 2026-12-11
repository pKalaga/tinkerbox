package tokenproxy

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Mode selects filtering rules for a command's output.
type Mode string

const (
	ModeAuto    Mode = "auto"
	ModeTest    Mode = "test"
	ModeGit     Mode = "git"
	ModeBuild   Mode = "build"
	ModeGeneric Mode = "generic"
)

// ParseMode validates a user-supplied mode string.
func ParseMode(raw string) (Mode, error) {
	switch Mode(strings.ToLower(strings.TrimSpace(raw))) {
	case "", ModeAuto:
		return ModeAuto, nil
	case ModeTest:
		return ModeTest, nil
	case ModeGit:
		return ModeGit, nil
	case ModeBuild:
		return ModeBuild, nil
	case ModeGeneric:
		return ModeGeneric, nil
	default:
		return "", fmt.Errorf("unsupported mode %q (expected: auto, test, git, build, generic)", raw)
	}
}

// Options configures compression. Zero values select defaults.
type Options struct {
	// Mode selects tool-specific folding rules (default: ModeAuto).
	Mode Mode

	// CommandHint identifies the command, such as "go test -v ./...".
	// ModeAuto checks it before inspecting output.
	CommandHint string

	// MaxTokens sets the estimated body budget (default: 1200).
	// Negative values disable budgeting, not filtering or folding.
	// Omission markers and the footer can exceed this target.
	MaxTokens int

	// MaxLineBytes sets the line truncation threshold (default: 4096).
	// The omission marker adds bytes beyond the retained text.
	MaxLineBytes int

	// DedupThreshold sets the matching-template threshold for folding (default: 3).
	DedupThreshold int

	// ContextLines requests nearby lines after pinned lines fit the budget.
	// Zero selects two lines; negative values disable context.
	ContextLines int

	// RawLogDir enables saving captured raw bytes when compression is detected.
	// Empty disables saving. Write failures leave Result.RawLogPath empty.
	RawLogDir string

	// ExitCode records the child process exit code when invoked via RunCommand.
	ExitCode int

	// AlwaysShowStats appends savings even when compression is not detected.
	AlwaysShowStats bool
}

func (o Options) withDefaults() Options {
	if o.Mode == "" {
		o.Mode = ModeAuto
	}
	if o.MaxTokens == 0 {
		o.MaxTokens = 1200
	}
	if o.MaxLineBytes == 0 {
		o.MaxLineBytes = 4096
	}
	if o.DedupThreshold <= 0 {
		o.DedupThreshold = 3
	}
	if o.ContextLines < 0 {
		o.ContextLines = 0
	} else if o.ContextLines == 0 {
		o.ContextLines = 2
	}
	return o
}

// StageMetrics records byte and line counts, estimated tokens, and elapsed time.
type StageMetrics struct {
	RawBytes             int     `json:"raw_bytes"`
	RawLines             int     `json:"raw_lines"`
	RawTokens            int     `json:"raw_tokens"`
	AfterSanitizeBytes   int     `json:"after_sanitize_bytes"`
	SanitizeBytesRemoved int     `json:"sanitize_bytes_removed"`
	TruncatedLongLines   int     `json:"truncated_long_lines"`
	AfterModeLines       int     `json:"after_mode_lines"`
	ModeLinesFolded      int     `json:"mode_lines_folded"`
	AfterDedupLines      int     `json:"after_dedup_lines"`
	DedupLinesFolded     int     `json:"dedup_lines_folded"`
	FinalBytes           int     `json:"final_bytes"`
	FinalLines           int     `json:"final_lines"`
	FinalTokens          int     `json:"final_tokens"`
	BudgetLinesOmitted   int     `json:"budget_lines_omitted"`
	PinnedSignalLines    int     `json:"pinned_signal_lines"`
	SavedTokens          int     `json:"saved_tokens"`
	SavedPercent         float64 `json:"saved_percent"`
	DurationMicros       int64   `json:"duration_micros"`
}

// Result contains compressed output, capture metadata, and stage metrics.
type Result struct {
	Output       string       `json:"output"`
	DetectedMode Mode         `json:"detected_mode"`
	RawLogPath   string       `json:"raw_log_path,omitempty"`
	ExitCode     int          `json:"exit_code"`
	Compressed   bool         `json:"compressed"`
	Metrics      StageMetrics `json:"metrics"`
}

// annotatedLine pairs a line of output with metadata computed across stages.
type annotatedLine struct {
	text   string
	pinned bool // Consider before ordinary lines during budgeting.
}

// CompressString compresses command output.
func CompressString(raw string, opts Options) Result {
	return CompressBytes([]byte(raw), opts)
}

// CompressBytes cleans terminal output, filters routine lines, folds repetition,
// and selects lines within an estimated token budget. Raw-log saving is optional.
func CompressBytes(raw []byte, opts Options) Result {
	start := time.Now()
	opts = opts.withDefaults()

	metrics := StageMetrics{
		RawBytes:  len(raw),
		RawTokens: EstimateTokens(string(raw)),
	}

	if len(raw) == 0 {
		metrics.DurationMicros = time.Since(start).Microseconds()
		return Result{
			DetectedMode: resolveMode(opts.Mode, opts.CommandHint, nil),
			ExitCode:     opts.ExitCode,
			Metrics:      metrics,
		}
	}

	metrics.RawLines = countLines(raw)

	// Clean terminal formatting before classifying lines.
	clean, removedBytes := SanitizeTerminalBytes(raw)
	metrics.AfterSanitizeBytes = len(clean)
	metrics.SanitizeBytesRemoved = removedBytes

	lines, truncCount := SplitLinesBounded(clean, opts.MaxLineBytes)
	metrics.TruncatedLongLines = truncCount

	mode := resolveMode(opts.Mode, opts.CommandHint, lines)

	filtered, modeFolded := applyModeFilter(mode, lines, opts.ExitCode)
	metrics.AfterModeLines = len(filtered)
	metrics.ModeLinesFolded = modeFolded

	deduped, dedupFolded := foldRepeatedTemplates(filtered, opts.DedupThreshold)
	metrics.AfterDedupLines = len(deduped)
	metrics.DedupLinesFolded = dedupFolded

	// Count before budgeting; some pinned lines may not fit.
	for _, al := range deduped {
		if al.pinned {
			metrics.PinnedSignalLines++
		}
	}

	finalLines, budgetOmitted := enforceTokenBudget(deduped, opts.MaxTokens, opts.ContextLines)
	metrics.BudgetLinesOmitted = budgetOmitted

	body := strings.Join(finalLines, "\n")

	// Small formatting changes alone do not trigger raw-log saving.
	compressed := modeFolded > 0 || dedupFolded > 0 || budgetOmitted > 0 || truncCount > 0 || removedBytes > 32

	var rawLogPath string
	if compressed && opts.RawLogDir != "" {
		if savedPath, err := writeRawLog(opts.RawLogDir, raw); err == nil {
			rawLogPath = savedPath
		}
	}

	// The footer reports body savings; final metrics include the footer.
	bodyTokens := EstimateTokens(body)
	footer := buildFooter(metrics.RawTokens, bodyTokens, rawLogPath, compressed, opts.AlwaysShowStats)

	output := body
	if footer != "" {
		if output != "" {
			output += "\n" + footer
		} else {
			output = footer
		}
	}

	metrics.FinalBytes = len(output)
	metrics.FinalLines = countLines([]byte(output))
	metrics.FinalTokens = EstimateTokens(output)
	metrics.SavedTokens = metrics.RawTokens - metrics.FinalTokens
	if metrics.SavedTokens < 0 {
		metrics.SavedTokens = 0
	}
	if metrics.RawTokens > 0 {
		metrics.SavedPercent = (float64(metrics.SavedTokens) / float64(metrics.RawTokens)) * 100.0
	}
	metrics.DurationMicros = time.Since(start).Microseconds()

	return Result{
		Output:       output,
		DetectedMode: mode,
		RawLogPath:   rawLogPath,
		ExitCode:     opts.ExitCode,
		Compressed:   compressed,
		Metrics:      metrics,
	}
}

func resolveMode(requested Mode, cmdHint string, lines []string) Mode {
	if requested != ModeAuto && requested != "" {
		return requested
	}

	// A command hint takes precedence over output patterns.
	lowerCmd := strings.ToLower(cmdHint)
	if lowerCmd != "" {
		switch {
		case containsAny(lowerCmd, "go test", "pytest", "unittest", "jest", "vitest", "cargo test", "npm test", "rspec", "phpunit"):
			return ModeTest
		case strings.HasPrefix(lowerCmd, "git ") || strings.Contains(lowerCmd, " git "):
			return ModeGit
		case containsAny(lowerCmd, "docker build", "go build", "cargo build", "tsc", "npm run build", "webpack", "vite build", "make", "mvn", "gradle"):
			return ModeBuild
		}
	}

	// Limit content detection to the first 80 lines.
	sampleLimit := len(lines)
	if sampleLimit > 80 {
		sampleLimit = 80
	}
	testHits, gitHits, buildHits := 0, 0, 0
	for i := 0; i < sampleLimit; i++ {
		l := lines[i]
		switch {
		case strings.HasPrefix(l, "=== RUN ") || strings.HasPrefix(l, "--- PASS:") || strings.HasPrefix(l, "--- FAIL:") ||
			strings.HasPrefix(l, "collected ") && strings.Contains(l, " items") ||
			strings.Contains(l, "PASSED [") || strings.Contains(l, "FAILED ["):
			testHits += 2
		case strings.HasPrefix(l, "diff --git ") || strings.HasPrefix(l, "@@ -") ||
			strings.HasPrefix(l, "On branch ") || strings.Contains(l, "Changes not staged for commit:"):
			gitHits += 2
		case strings.HasPrefix(l, "#") && (strings.Contains(l, " CACHED") || strings.Contains(l, " DONE ")) ||
			strings.HasPrefix(l, "Compiling ") || strings.HasPrefix(l, "Downloading ") ||
			strings.Contains(l, "error TS") || strings.Contains(l, "error[E"):
			buildHits += 2
		}
	}

	switch {
	case testHits >= 2 && testHits >= gitHits && testHits >= buildHits:
		return ModeTest
	case gitHits >= 2 && gitHits >= buildHits:
		return ModeGit
	case buildHits >= 2:
		return ModeBuild
	default:
		return ModeGeneric
	}
}

func applyModeFilter(mode Mode, lines []string, exitCode int) ([]annotatedLine, int) {
	switch mode {
	case ModeTest:
		return filterTestMode(lines, exitCode)
	case ModeGit:
		return filterGitMode(lines)
	case ModeBuild:
		return filterBuildMode(lines)
	default:
		return filterGenericMode(lines)
	}
}

// filterTestMode summarizes routine test lines and pins recognized failures.
func filterTestMode(lines []string, exitCode int) ([]annotatedLine, int) {
	out := make([]annotatedLine, 0, len(lines))
	folded := 0
	passedCount := 0
	skippedCount := 0
	inFailureBlock := false

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)

		// Check pass markers first: TestCircuitOpenError can be a passing test.
		if isTestPassChatter(trimmed) {
			inFailureBlock = false
			if strings.HasPrefix(trimmed, "--- PASS:") || strings.Contains(trimmed, " PASSED") ||
				strings.HasPrefix(trimmed, "✓ ") || strings.HasSuffix(trimmed, " ... ok") {
				passedCount++
			} else if strings.HasPrefix(trimmed, "--- SKIP:") || strings.Contains(trimmed, " SKIPPED") {
				skippedCount++
			}
			folded++
			continue
		}

		if isTestFailureStart(trimmed) {
			inFailureBlock = true
			out = append(out, annotatedLine{text: line, pinned: true})
			continue
		}

		// Retain summaries during filtering; budgeting may still omit them.
		if isTestSummaryLine(trimmed) {
			inFailureBlock = false
			out = append(out, annotatedLine{
				text:   line,
				pinned: strings.HasPrefix(trimmed, "FAIL") || exitCode != 0,
			})
			continue
		}

		// Treat indented details and assertion prefixes as part of the failure.
		if inFailureBlock && (strings.HasPrefix(line, "    ") || strings.HasPrefix(line, "\t") ||
			strings.HasPrefix(trimmed, "E ") || strings.HasPrefix(trimmed, "> ")) {
			out = append(out, annotatedLine{text: line, pinned: true})
			continue
		}

		// Collapse redundant blank lines outside failure blocks.
		if trimmed == "" {
			if len(out) > 0 && out[len(out)-1].text == "" {
				folded++
				continue
			}
			inFailureBlock = false
			out = append(out, annotatedLine{text: ""})
			continue
		}

		out = append(out, annotatedLine{
			text:   line,
			pinned: isHighSignalLine(trimmed),
		})
	}

	if folded > 0 && (passedCount > 0 || skippedCount > 0) {
		summary := fmt.Sprintf("[test filter: folded %d passing/chatter lines (%d passed, %d skipped); failures preserved verbatim]",
			folded, passedCount, skippedCount)
		out = append([]annotatedLine{{text: summary, pinned: true}}, out...)
	}

	return out, folded
}

func isTestPassChatter(trimmed string) bool {
	if trimmed == "" {
		return false
	}
	return strings.HasPrefix(trimmed, "=== RUN ") ||
		strings.HasPrefix(trimmed, "=== PAUSE ") ||
		strings.HasPrefix(trimmed, "=== CONT ") ||
		strings.HasPrefix(trimmed, "--- PASS:") ||
		strings.HasPrefix(trimmed, "--- SKIP:") ||
		strings.HasPrefix(trimmed, "✓ ") ||
		(strings.HasPrefix(trimmed, "test ") && strings.HasSuffix(trimmed, "... ok")) ||
		(strings.Contains(trimmed, " PASSED") && !strings.Contains(trimmed, "FAILED")) ||
		(strings.Contains(trimmed, " SKIPPED") && !strings.Contains(trimmed, "FAILED"))
}

func isTestFailureStart(trimmed string) bool {
	return strings.HasPrefix(trimmed, "--- FAIL:") ||
		strings.HasPrefix(trimmed, "FAIL\t") ||
		strings.HasPrefix(trimmed, "FAIL ") ||
		trimmed == "FAIL" ||
		strings.HasPrefix(trimmed, "FAILED ") ||
		strings.HasPrefix(trimmed, "✕ ") ||
		strings.HasPrefix(trimmed, "× ") ||
		(strings.HasPrefix(trimmed, "___") && strings.HasSuffix(trimmed, "___")) ||
		strings.HasPrefix(trimmed, "Traceback (most recent call last):")
}

func isTestSummaryLine(trimmed string) bool {
	return strings.HasPrefix(trimmed, "ok  \t") ||
		strings.HasPrefix(trimmed, "ok \t") ||
		trimmed == "PASS" ||
		strings.HasPrefix(trimmed, "FAIL\t") ||
		strings.HasPrefix(trimmed, "Ran ") && strings.Contains(trimmed, " test") ||
		strings.HasPrefix(trimmed, "test result:") ||
		(strings.HasPrefix(trimmed, "===") && (strings.Contains(trimmed, " passed") || strings.Contains(trimmed, " failed")))
}

// filterGitMode removes status hints and index hashes, then pins diff headers.
func filterGitMode(lines []string) ([]annotatedLine, int) {
	out := make([]annotatedLine, 0, len(lines))
	folded := 0

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)

		// Drop Git's repetitive instructional hints in `git status`.
		if strings.HasPrefix(trimmed, `(use "git `) && strings.HasSuffix(trimmed, ")") {
			folded++
			continue
		}

		// Drop low-value `index a1b2c3d..f4e5d6a 100644` metadata in `git diff`.
		if strings.HasPrefix(line, "index ") && strings.Contains(line, "..") {
			folded++
			continue
		}

		// Collapse duplicate blank lines.
		if trimmed == "" {
			if len(out) > 0 && out[len(out)-1].text == "" {
				folded++
				continue
			}
			out = append(out, annotatedLine{text: ""})
			continue
		}

		pinned := strings.HasPrefix(line, "diff --git ") ||
			strings.HasPrefix(line, "@@ ") ||
			strings.HasPrefix(line, "CONFLICT ") ||
			strings.HasPrefix(line, "fatal:") ||
			strings.HasPrefix(line, "error:")
		out = append(out, annotatedLine{text: line, pinned: pinned})
	}

	return out, folded
}

// filterBuildMode summarizes progress and pins recognized diagnostics.
func filterBuildMode(lines []string) ([]annotatedLine, int) {
	out := make([]annotatedLine, 0, len(lines))
	folded := 0
	cachedLayers := 0
	progressSteps := 0

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)

		if isHighSignalLine(trimmed) {
			out = append(out, annotatedLine{text: line, pinned: true})
			continue
		}

		// Fold Docker BuildKit cached/transfer chatter and Cargo/npm downloads.
		if strings.HasPrefix(trimmed, "#") && (strings.HasSuffix(trimmed, " CACHED") ||
			strings.Contains(trimmed, " transferring context:") ||
			strings.Contains(trimmed, " exporting layers")) {
			cachedLayers++
			folded++
			continue
		}
		if strings.HasPrefix(trimmed, "Downloading ") ||
			strings.HasPrefix(trimmed, "Downloaded ") ||
			strings.HasPrefix(trimmed, "Compiling ") ||
			strings.HasPrefix(trimmed, "Checking ") ||
			strings.HasPrefix(trimmed, "go: downloading ") {
			progressSteps++
			folded++
			continue
		}

		if trimmed == "" {
			if len(out) > 0 && out[len(out)-1].text == "" {
				folded++
				continue
			}
			out = append(out, annotatedLine{text: ""})
			continue
		}

		out = append(out, annotatedLine{text: line})
	}

	if folded > 0 && (cachedLayers > 0 || progressSteps > 0) {
		summary := fmt.Sprintf("[build filter: folded %d routine progress lines (%d cached layers, %d compile/download steps); diagnostics preserved]",
			folded, cachedLayers, progressSteps)
		out = append([]annotatedLine{{text: summary, pinned: true}}, out...)
	}

	return out, folded
}

func filterGenericMode(lines []string) ([]annotatedLine, int) {
	out := make([]annotatedLine, 0, len(lines))
	folded := 0

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			if len(out) > 0 && out[len(out)-1].text == "" {
				folded++
				continue
			}
			out = append(out, annotatedLine{text: ""})
			continue
		}
		out = append(out, annotatedLine{
			text:   line,
			pinned: isHighSignalLine(trimmed),
		})
	}

	return out, folded
}

// isHighSignalLine recognizes diagnostics to prioritize during budgeting.
func isHighSignalLine(trimmed string) bool {
	if trimmed == "" {
		return false
	}
	lower := strings.ToLower(trimmed)

	// Explicit error / crash / failure markers.
	if containsAny(lower,
		"panic:",
		"fatal:",
		"fatal error",
		"traceback (most recent call last)",
		"assertionerror",
		"segmentation fault",
		"undefined:",
		"syntaxerror",
		"typeerror",
		"referenceerror",
		"error ts",
		"error[e",
		"cannot find ",
		"failed:",
		"--- fail:",
		"conflict (",
	) {
		return true
	}

	// Structured log levels like `ERROR `, `[ERROR]`, `level=error`.
	if strings.HasPrefix(trimmed, "ERROR") ||
		strings.Contains(trimmed, " ERROR ") ||
		strings.Contains(trimmed, "[ERROR]") ||
		strings.Contains(lower, "level=error") ||
		strings.Contains(lower, "level=fatal") {
		return true
	}

	// Compiler diagnostics formatted as `path/file.ext:line:col:` or `path/file.ext:line:`.
	if looksLikeCodeLocation(trimmed) {
		return true
	}

	return false
}

// looksLikeCodeLocation recognizes locations such as "resilience.go:142:18:".
func looksLikeCodeLocation(s string) bool {
	// Look for `.go:`, `.py:`, `.ts:`, `.tsx:`, `.js:`, `.rs:`, `.c:`, `.cpp:`, `.java:`
	// followed immediately by a digit (line number).
	for _, ext := range []string{".go:", ".py:", ".ts:", ".tsx:", ".js:", ".rs:", ".java:", ".c:", ".cpp:"} {
		idx := strings.Index(s, ext)
		if idx > 0 {
			after := idx + len(ext)
			if after < len(s) && isASCIIDigit(s[after]) {
				return true
			}
		}
	}
	return false
}

// foldRepeatedTemplates groups adjacent and interleaved matches, except pinned lines.
func foldRepeatedTemplates(lines []annotatedLine, threshold int) ([]annotatedLine, int) {
	if len(lines) == 0 || threshold <= 1 {
		return lines, 0
	}

	// First pass: fold contiguous bursts of identical structural templates.
	out := make([]annotatedLine, 0, len(lines))
	folded := 0

	i := 0
	for i < len(lines) {
		cur := lines[i]

		// Never fold pinned high-signal lines or blank separator lines.
		if cur.pinned || strings.TrimSpace(cur.text) == "" {
			out = append(out, cur)
			i++
			continue
		}

		tmpl := NormalizeTemplate(cur.text)
		j := i + 1
		for j < len(lines) && !lines[j].pinned && strings.TrimSpace(lines[j].text) != "" &&
			NormalizeTemplate(lines[j].text) == tmpl {
			j++
		}

		runLen := j - i
		if runLen >= threshold {
			// Keep real values in one example; report how many matches it replaces.
			out = append(out, cur)
			extra := runLen - 1
			folded += extra
			out = append(out, annotatedLine{
				text: fmt.Sprintf("  ... [×%d similar lines folded | template: %s]", extra, truncatePreview(tmpl, 90)),
			})
		} else {
			out = append(out, lines[i:j]...)
		}
		i = j
	}

	// Cap interleaved matches, such as A, B, A, B, after the per-template threshold.
	seen := make(map[string]int, 64)
	suppressed := make(map[string]int)
	final := make([]annotatedLine, 0, len(out))

	for _, al := range out {
		if al.pinned || strings.TrimSpace(al.text) == "" || strings.HasPrefix(strings.TrimSpace(al.text), "... [×") {
			final = append(final, al)
			continue
		}
		tmpl := NormalizeTemplate(al.text)
		seen[tmpl]++
		if seen[tmpl] > threshold {
			suppressed[tmpl]++
			folded++
			continue
		}
		final = append(final, al)
	}

	if len(suppressed) > 0 {
		totalSuppressed := 0
		for _, c := range suppressed {
			totalSuppressed += c
		}
		final = append(final, annotatedLine{
			text: fmt.Sprintf("[dedup: folded %d additional interleaved repetitive lines across %d template(s)]",
				totalSuppressed, len(suppressed)),
		})
	}

	return final, folded
}

func truncatePreview(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return trimUTF8Prefix(s, maxLen-3) + "..."
}

// enforceTokenBudget selects pinned lines, context, then the start and end.
// Pinned lines can be omitted when they do not fit. Markers can exceed the target.
func enforceTokenBudget(lines []annotatedLine, maxTokens int, contextLines int) ([]string, int) {
	if len(lines) == 0 {
		return nil, 0
	}

	// Precompute per-line token cost once (adding 1 token for the '\n' joiner).
	costs := make([]int, len(lines))
	totalCost := 0
	for i, al := range lines {
		c := EstimateTokens(al.text) + 1
		costs[i] = c
		totalCost += c
	}

	// Fast path: already within budget (or budgeting disabled with MaxTokens < 0).
	if maxTokens < 0 || totalCost <= maxTokens {
		plain := make([]string, len(lines))
		for i, al := range lines {
			plain[i] = al.text
		}
		return plain, 0
	}

	keep := make([]bool, len(lines))
	used := 0

	// Reserve small overhead for omission markers so output stays near maxTokens.
	const markerReserve = 24
	budget := maxTokens - markerReserve
	if budget < 32 {
		budget = maxTokens
	}

	// Select pinned lines before context so nearby text cannot displace an error.
	for i, al := range lines {
		if al.pinned && !keep[i] && used+costs[i] <= budget {
			keep[i] = true
			used += costs[i]
		}
	}
	// Add context only around pinned lines that fit.
	if contextLines > 0 {
		for i, al := range lines {
			if !al.pinned || !keep[i] {
				continue
			}
			lo := i - contextLines
			if lo < 0 {
				lo = 0
			}
			hi := i + contextLines
			if hi >= len(lines) {
				hi = len(lines) - 1
			}
			for k := lo; k <= hi; k++ {
				if !keep[k] && used+costs[k] <= budget {
					keep[k] = true
					used += costs[k]
				}
			}
		}
	}

	// Give the start roughly 20% of the remainder, or all of a small remainder.
	remaining := budget - used
	if remaining > 0 {
		headBudget := remaining / 5
		if headBudget < 20 {
			headBudget = remaining
		}
		headUsed := 0
		for i := 0; i < len(lines) && headUsed < headBudget; i++ {
			if keep[i] {
				continue
			}
			if used+costs[i] > budget || headUsed+costs[i] > headBudget {
				break
			}
			keep[i] = true
			used += costs[i]
			headUsed += costs[i]
		}
	}

	// Use the rest for recent output and summaries at the end.
	for i := len(lines) - 1; i >= 0 && used < budget; i-- {
		if keep[i] {
			continue
		}
		if used+costs[i] > budget {
			break
		}
		keep[i] = true
		used += costs[i]
	}

	// Preserve input order and mark each omitted range.
	result := make([]string, 0, len(lines))
	omittedTotal := 0

	i := 0
	for i < len(lines) {
		if keep[i] {
			result = append(result, lines[i].text)
			i++
			continue
		}
		gapStart := i
		gapTokens := 0
		for i < len(lines) && !keep[i] {
			gapTokens += costs[i]
			i++
		}
		gapLines := i - gapStart
		omittedTotal += gapLines
		result = append(result, fmt.Sprintf("... [omitted %d low-signal lines (~%d tokens)] ...", gapLines, gapTokens))
	}

	return result, omittedTotal
}

func writeRawLog(dir string, raw []byte) (string, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	shortHash := hex.EncodeToString(sum[:4])
	name := fmt.Sprintf("snip-%s-%s.log", time.Now().UTC().Format("20060102-150405"), shortHash)
	fullPath := filepath.Join(dir, name)
	if err := os.WriteFile(fullPath, raw, 0o600); err != nil {
		return "", err
	}
	return fullPath, nil
}

func buildFooter(rawTokens, finalTokens int, rawLogPath string, compressed, alwaysShow bool) string {
	if !compressed && !alwaysShow {
		return ""
	}
	saved := rawTokens - finalTokens
	if saved < 0 {
		saved = 0
	}
	pct := 0.0
	if rawTokens > 0 {
		pct = (float64(saved) / float64(rawTokens)) * 100.0
	}

	if rawLogPath != "" {
		return fmt.Sprintf("[snip: saved %.0f%% (%d -> %d est. tokens) | full raw log: %s]",
			pct, rawTokens, finalTokens, rawLogPath)
	}
	return fmt.Sprintf("[snip: saved %.0f%% (%d -> %d est. tokens)]",
		pct, rawTokens, finalTokens)
}

func countLines(b []byte) int {
	if len(b) == 0 {
		return 0
	}
	n := 1
	for i, c := range b {
		if c == '\n' && i < len(b)-1 {
			n++
		}
	}
	return n
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}
