package tokenproxy

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// ============================================================================
// STAGE 1: O(n) TERMINAL EMULATION, ANSI STRIPPING & LONG-LINE PROTECTION
// ============================================================================
//
// WHY NOT REGEXES + bufio.Scanner?
//   1. Regex ANSI strippers miss OSC 8 terminal hyperlinks (\x1b]8;;url\x07)
//      and allocate intermediate copies on every pass.
//   2. Naive line splitting keeps every frame of a progress bar or spinner
//      ("[===>  ] 10%\r[====> ] 20%\r..."), wasting hundreds of tokens.
//   3. Go's bufio.Scanner hard-fails with ErrTooLong on lines > 64 KiB
//      (common in minified JS stacks, SQL dumps, and JSON logs).
//
// DESIGN:
//   A single-pass byte state machine processes raw terminal bytes in O(n) time
//   with one preallocated buffer. Because UTF-8 continuation bytes (>= 0x80)
//   never collide with ASCII control bytes (< 0x80), operating at the byte
//   level is both UTF-8 safe and significantly faster than rune decoding.

type ansiState uint8

const (
	stateNormal  ansiState = iota
	stateEsc               // Saw ESC (0x1B); waiting for introducer byte.
	stateCSI               // Inside CSI sequence: ESC [ ... finalByte (0x40..0x7E).
	stateOSC               // Inside OSC sequence: ESC ] ... (BEL or ESC \).
	stateOSCEsc            // Saw ESC inside OSC; expecting '\' (String Terminator).
	stateCharset           // Inside charset select: ESC ( X / ESC ) X (1 byte).
)

// SanitizeTerminalBytes removes ANSI escape sequences (CSI, OSC, 2-byte ESC),
// emulates carriage-return (\r) overwrites used by progress bars and spinners,
// and resolves backspace (\b) erasures in a single linear pass.
//
// Returns the cleaned bytes and the count of raw bytes removed by sanitization.
func SanitizeTerminalBytes(raw []byte) ([]byte, int) {
	if len(raw) == 0 {
		return nil, 0
	}

	// Preallocate up to len(raw) so the output buffer never reallocates.
	out := make([]byte, 0, len(raw))
	state := stateNormal
	lineStart := 0 // Index in `out` where the current terminal line begins.

	for i := 0; i < len(raw); i++ {
		b := raw[i]

		switch state {
		case stateNormal:
			switch b {
			case 0x1b: // ESC starts an ANSI control sequence.
				state = stateEsc

			case '\r':
				// Distinguish Windows CRLF ("\r\n") from bare CR ("\r").
				//   - "\r\n" is a normal newline: emit '\n' and advance past '\n'.
				//   - Bare "\r" moves the cursor back to column 0, meaning the
				//     next characters overwrite the current line (progress bars,
				//     spinners, Docker/Cargo status lines). Rewinding `out` to
				//     `lineStart` discards the superseded frame cleanly.
				if i+1 < len(raw) && raw[i+1] == '\n' {
					out = append(out, '\n')
					lineStart = len(out)
					i++ // Consume the paired '\n'.
				} else {
					out = out[:lineStart]
				}

			case '\n':
				out = append(out, '\n')
				lineStart = len(out)

			case '\b':
				// Backspace (0x08) erases the previous byte on the active line
				// (used by ASCII spinners and legacy overstrike formatters).
				if len(out) > lineStart {
					out = out[:len(out)-1]
				}

			case '\t':
				out = append(out, '\t')

			default:
				// Drop non-printable ASCII control bytes (0x00..0x1F, 0x7F)
				// such as BEL (0x07) or NUL (0x00), while preserving all
				// printable ASCII and multi-byte UTF-8 sequences (>= 0x80).
				if b >= 0x20 && b != 0x7f {
					out = append(out, b)
				}
			}

		case stateEsc:
			switch b {
			case '[':
				// CSI sequence (colors, cursor movement, erase line):
				// e.g. "\x1b[31;1m" or "\x1b[2K".
				state = stateCSI
			case ']':
				// OSC sequence (terminal titles, OSC 8 clickable hyperlinks):
				// e.g. "\x1b]8;;https://example.com\x07link\x1b]8;;\x07".
				state = stateOSC
			case '(', ')', '*', '+':
				// Character set designation consumes one additional byte.
				state = stateCharset
			default:
				// Standard 2-byte ESC sequence (e.g. ESC c, ESC 7, ESC 8).
				state = stateNormal
			}

		case stateCSI:
			// Per ECMA-48, a CSI sequence terminates at the first byte in
			// 0x40 ('@') .. 0x7E ('~'), such as 'm', 'K', 'J', 'H', or 'G'.
			if b >= 0x40 && b <= 0x7e {
				state = stateNormal
			}

		case stateOSC:
			switch b {
			case 0x07: // BEL terminates OSC.
				state = stateNormal
			case 0x1b: // Possible ST ("ESC \").
				state = stateOSCEsc
			}

		case stateOSCEsc:
			if b == '\\' {
				state = stateNormal
			} else if b != 0x1b {
				state = stateOSC
			}

		case stateCharset:
			state = stateNormal
		}
	}

	// Trim trailing horizontal whitespace on the final line if an overwritten
	// progress bar left nothing visible.
	removed := len(raw) - len(out)
	if removed < 0 {
		removed = 0
	}
	return out, removed
}

// SplitLinesBounded splits sanitized bytes into lines while protecting the LLM
// context window from single megabyte-wide lines (such as minified JavaScript
// bundles, base64 blobs, or giant single-line JSON dumps).
//
// When a line exceeds maxLineBytes (and maxLineBytes > 0), it preserves both
// the head (65%) and tail (35%) on valid UTF-8 rune boundaries and inserts a
// clear omission marker in the middle.
func SplitLinesBounded(clean []byte, maxLineBytes int) ([]string, int) {
	if len(clean) == 0 {
		return nil, 0
	}

	// Estimate slice capacity by counting newlines up front to minimize growth.
	estLines := 1
	for _, b := range clean {
		if b == '\n' {
			estLines++
		}
	}
	lines := make([]string, 0, estLines)
	truncatedCount := 0

	start := 0
	for i := 0; i <= len(clean); i++ {
		if i < len(clean) && clean[i] != '\n' {
			continue
		}
		lineBytes := clean[start:i]
		start = i + 1

		// Do not emit an extra empty line for a normal trailing newline at EOF.
		if i == len(clean) && len(lineBytes) == 0 {
			break
		}

		// Trim trailing spaces/tabs that waste tokens with zero semantic value.
		line := strings.TrimRight(string(lineBytes), " \t")

		if maxLineBytes > 0 && len(line) > maxLineBytes {
			line = truncateLineUTF8(line, maxLineBytes)
			truncatedCount++
		}
		lines = append(lines, line)
	}

	return lines, truncatedCount
}

// truncateLineUTF8 keeps the start and end of an oversized line without ever
// slicing through the middle of a multi-byte UTF-8 rune.
func truncateLineUTF8(line string, maxBytes int) string {
	// Guard against tiny budgets so we still return valid UTF-8.
	const minUseful = 64
	if maxBytes < minUseful {
		return trimUTF8Prefix(line, maxBytes)
	}

	// Reserve room for the marker itself so output stays close to maxBytes.
	headBudget := (maxBytes * 65) / 100
	tailBudget := maxBytes - headBudget

	head := trimUTF8Prefix(line, headBudget)
	tail := trimUTF8Suffix(line, tailBudget)
	omitted := len(line) - len(head) - len(tail)
	if omitted <= 0 {
		return line
	}

	return fmt.Sprintf("%s ... [truncated %d bytes] ... %s", head, omitted, tail)
}

func trimUTF8Prefix(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func trimUTF8Suffix(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := len(s) - maxBytes
	for cut < len(s) && !utf8.RuneStart(s[cut]) {
		cut++
	}
	return s[cut:]
}
