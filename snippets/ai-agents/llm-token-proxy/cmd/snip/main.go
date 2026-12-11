package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	tokenproxy "github.com/pKalaga/tinkerbox/snippets/ai-agents/llm-token-proxy"
)

// snip is a fast, zero-dependency CLI output proxy for LLM coding agents.
//
// Usage:
//   1. Wrap a command (preserves exact exit code):
//        snip -- go test -v ./...
//        snip -mode build -max-tokens 900 -- docker build .
//
//   2. Filter piped stdin:
//        git diff | snip -mode git -max-tokens 800
//        pytest -vv | snip -json
func main() {
	os.Exit(run(os.Args[1:]))
}

func run(argv []string) int {
	fs := flag.NewFlagSet("snip", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	defaultRawDir := filepath.Join(os.TempDir(), "snip-logs")

	modeFlag := fs.String("mode", "auto", "Compression profile: auto, test, git, build, generic")
	maxTokens := fs.Int("max-tokens", 1200, "Maximum estimated tokens in output (-1 disables budget trimming)")
	maxLineBytes := fs.Int("max-line-bytes", 4096, "Maximum bytes per line before UTF-8 middle truncation")
	dedupThreshold := fs.Int("dedup", 3, "Minimum matching structural templates before folding")
	contextLines := fs.Int("context", 2, "Lines of context to pin around each detected error/failure")
	rawDir := fs.String("raw-dir", defaultRawDir, "Directory for lossless raw log spillover")
	noRawSave := fs.Bool("no-raw-save", false, "Disable writing raw logs to disk")
	alwaysStats := fs.Bool("stats", false, "Always append the 1-line token savings footer")
	jsonOut := fs.Bool("json", false, "Emit structured JSON output (ideal for MCP tools & agent harnesses)")
	timeout := fs.Duration("timeout", 0, "Optional command timeout (e.g., 2m); 0 disables timeout")

	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, "snip — LLM Token-Saving CLI Output Proxy\n\n")
		fmt.Fprintf(os.Stderr, "Usage:\n")
		fmt.Fprintf(os.Stderr, "  snip [flags] -- <command> [args...]\n")
		fmt.Fprintf(os.Stderr, "  <command> | snip [flags]\n\n")
		fmt.Fprintf(os.Stderr, "Flags:\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(argv); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}

	mode, err := tokenproxy.ParseMode(*modeFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "snip: %v\n", err)
		return 2
	}

	opts := tokenproxy.Options{
		Mode:            mode,
		MaxTokens:       *maxTokens,
		MaxLineBytes:    *maxLineBytes,
		DedupThreshold:  *dedupThreshold,
		ContextLines:    *contextLines,
		RawLogDir:       *rawDir,
		AlwaysShowStats: *alwaysStats,
	}
	if *noRawSave {
		opts.RawLogDir = ""
	}

	ctx := context.Background()
	var cancel context.CancelFunc
	if *timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}

	cmdArgs := fs.Args()
	var res tokenproxy.Result

	if len(cmdArgs) > 0 {
		// Command wrapper mode: run child process and preserve its exit code.
		res, err = tokenproxy.RunCommand(ctx, cmdArgs[0], cmdArgs[1:], opts)
		if err != nil {
			fmt.Fprintf(os.Stderr, "snip: failed to execute %q: %v\n", cmdArgs[0], err)
			return 127
		}
	} else {
		// Pipe mode: ensure stdin isn't an interactive terminal waiting forever.
		if info, statErr := os.Stdin.Stat(); statErr == nil && (info.Mode()&os.ModeCharDevice) != 0 {
			fs.Usage()
			return 2
		}
		res, err = tokenproxy.CompressReader(os.Stdin, tokenproxy.DefaultMaxCaptureBytes, opts)
		if err != nil {
			fmt.Fprintf(os.Stderr, "snip: failed reading stdin: %v\n", err)
			return 1
		}
	}

	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(res); err != nil {
			fmt.Fprintf(os.Stderr, "snip: json encode error: %v\n", err)
			return 1
		}
	} else if res.Output != "" {
		if _, err := fmt.Fprintln(os.Stdout, res.Output); err != nil {
			fmt.Fprintf(os.Stderr, "snip: write error: %v\n", err)
			return 1
		}
	}

	return res.ExitCode
}
