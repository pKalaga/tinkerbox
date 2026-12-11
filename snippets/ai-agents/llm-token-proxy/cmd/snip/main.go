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

// snip shortens command output for AI agents.
//
// Usage:
//
//	snip -- go test -v ./...
//	git diff | snip -mode git -max-tokens 800
//
// Wrapper mode returns the child exit status; pipe mode cannot read upstream status.
func main() {
	os.Exit(run(os.Args[1:]))
}

func run(argv []string) int {
	fs := flag.NewFlagSet("snip", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	defaultRawDir := filepath.Join(os.TempDir(), "snip-logs")

	modeFlag := fs.String("mode", "auto", "Compression profile: auto, test, git, build, generic")
	maxTokens := fs.Int("max-tokens", 1200, "Estimated body token budget; markers/footer can exceed it (-1 disables trimming)")
	maxLineBytes := fs.Int("max-line-bytes", 4096, "Line truncation threshold in bytes; marker adds extra bytes")
	dedupThreshold := fs.Int("dedup", 3, "Matching-template threshold for folding repeated lines")
	contextLines := fs.Int("context", 2, "Nearby lines to keep when space allows (0 uses 2; negative disables)")
	rawDir := fs.String("raw-dir", defaultRawDir, "Directory for captured raw logs when output is compressed")
	noRawSave := fs.Bool("no-raw-save", false, "Disable writing raw logs to disk")
	alwaysStats := fs.Bool("stats", false, "Always append estimated token savings")
	jsonOut := fs.Bool("json", false, "Emit output, exit code, raw-log path, and metrics as JSON")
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
		res, err = tokenproxy.RunCommand(ctx, cmdArgs[0], cmdArgs[1:], opts)
		if err != nil {
			fmt.Fprintf(os.Stderr, "snip: failed to execute %q: %v\n", cmdArgs[0], err)
			return 127
		}
	} else {
		// Avoid waiting for input from an interactive terminal.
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
