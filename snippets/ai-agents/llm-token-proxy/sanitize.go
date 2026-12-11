package tokenproxy

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

type ansiState uint8

const (
	stateNormal  ansiState = iota
	stateEsc               // Saw ESC (0x1B); waiting for introducer byte.
	stateCSI               // Inside CSI sequence: ESC [ ... finalByte (0x40..0x7E).
	stateOSC               // Inside OSC sequence: ESC ] ... (BEL or ESC \).
	stateOSCEsc            // Saw ESC inside OSC; expecting '\' (String Terminator).
	stateCharset           // Inside charset select: ESC ( X / ESC ) X (1 byte).
)

// SanitizeTerminalBytes removes terminal escapes and old progress frames in O(n) time.
// It handles CSI (control sequence introducer), OSC (operating system command),
// and two-byte escapes. Bare carriage returns clear the current line;
// backspaces remove one byte, not a full Unicode character.
// It returns cleaned bytes and the number of bytes removed.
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
				// Keep Windows newlines; discard the old frame on a bare return.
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
				// Byte-level erasure supports ASCII spinners, not Unicode editing.
				if len(out) > lineStart {
					out = out[:len(out)-1]
				}

			case '\t':
				out = append(out, '\t')

			default:
				// Preserve text bytes; discard other ASCII controls.
				if b >= 0x20 && b != 0x7f {
					out = append(out, b)
				}
			}

		case stateEsc:
			switch b {
			case '[':
				// CSI: colors or cursor controls, such as "\x1b[31;1m".
				state = stateCSI
			case ']':
				// OSC: terminal titles or hyperlinks.
				state = stateOSC
			case '(', ')', '*', '+':
				// Character set designation consumes one additional byte.
				state = stateCharset
			default:
				// Standard 2-byte ESC sequence (e.g. ESC c, ESC 7, ESC 8).
				state = stateNormal
			}

		case stateCSI:
			// ECMA-48 ends CSI at the first byte from '@' through '~'.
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

	removed := len(raw) - len(out)
	if removed < 0 {
		removed = 0
	}
	return out, removed
}

// SplitLinesBounded splits lines without bufio.Scanner's default 64 KiB limit.
// If maxLineBytes is positive, longer lines retain a 65% prefix and 35% suffix,
// plus an omission marker. Cuts preserve UTF-8 boundaries in valid input.
// Limits under 64 bytes retain only a prefix, without a marker.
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

		line := strings.TrimRight(string(lineBytes), " \t")

		if maxLineBytes > 0 && len(line) > maxLineBytes {
			line = truncateLineUTF8(line, maxLineBytes)
			truncatedCount++
		}
		lines = append(lines, line)
	}

	return lines, truncatedCount
}

// truncateLineUTF8 retains the start and end without splitting UTF-8 characters.
func truncateLineUTF8(line string, maxBytes int) string {
	// Guard against tiny budgets so we still return valid UTF-8.
	const minUseful = 64
	if maxBytes < minUseful {
		return trimUTF8Prefix(line, maxBytes)
	}

	// The marker adds bytes beyond the retained prefix and suffix.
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
