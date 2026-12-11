package tokenproxy

import "strings"

// ============================================================================
// STAGE 3A: DRAIN-LITE STRUCTURAL LOG NORMALIZER (ZERO REGEXES)
// ============================================================================
//
// PROBLEM:
//   Exact-line deduplication (`uniq`) fails on real production logs because
//   nearly every line contains a unique timestamp, request UUID, latency, or
//   memory pointer:
//     2026-12-11T10:00:01Z WARN retry req=a1b2c3d4... latency=12.4ms attempt=1
//     2026-12-11T10:00:02Z WARN retry req=f9e8d7c6... latency=18.9ms attempt=2
//
// SOLUTION (INSPIRED BY THE DRAIN LOG-PARSING ALGORITHM):
//   Convert each line into a structural template by masking volatile fields
//   (timestamps, UUIDs, hex hashes, IPv4 addresses, durations, numbers) while
//   keeping static words and punctuation intact. Both lines above map to:
//     <TS> WARN retry req=<HEX> latency=<DUR> attempt=<NUM>
//
// WHY HAND-ROLLED SCANNING INSTEAD OF REGEXES?
//   Chaining 6–8 regexp.ReplaceAllString calls allocates 6–8 intermediate
//   strings per line and risks slow backtracking on adversarial logs. This
//   single-pass scanner guarantees O(len(line)) time with one strings.Builder.

// NormalizeTemplate maps a raw log line to a structural signature by replacing
// variable tokens (timestamps, UUIDs, hex digests, IPs, durations, numbers)
// with fixed placeholders.
func NormalizeTemplate(line string) string {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return ""
	}

	var b strings.Builder
	b.Grow(len(trimmed))

	n := len(trimmed)
	for i := 0; i < n; {
		ch := trimmed[i]

		// Preserve whitespace as a single space so indentation jitter does not
		// defeat template grouping.
		if ch == ' ' || ch == '\t' {
			b.WriteByte(' ')
			for i < n && (trimmed[i] == ' ' || trimmed[i] == '\t') {
				i++
			}
			continue
		}

		// Preserve common key=value and bracket delimiters so we normalize the
		// value inside `req=550e8400-...` or `(0.03s)` without swallowing keys.
		if isTemplateDelimiter(ch) {
			b.WriteByte(ch)
			i++
			continue
		}

		// Extract one contiguous token up to the next delimiter or whitespace.
		start := i
		for i < n && trimmed[i] != ' ' && trimmed[i] != '\t' && !isTemplateDelimiter(trimmed[i]) {
			i++
		}
		tok := trimmed[start:i]

		if placeholder, ok := classifyDynamicToken(tok); ok {
			b.WriteString(placeholder)
		} else {
			b.WriteString(tok)
		}
	}

	return b.String()
}

func isTemplateDelimiter(c byte) bool {
	switch c {
	case '=', '(', ')', '[', ']', '{', '}', ',', ';', '"', '\'':
		return true
	default:
		return false
	}
}

// classifyDynamicToken checks whether tok is a volatile runtime value and
// returns its structural placeholder.
func classifyDynamicToken(tok string) (string, bool) {
	if len(tok) == 0 {
		return "", false
	}

	// 1. UUID: 8-4-4-4-12 hex (36 chars).
	if isUUID(tok) {
		return "<UUID>", true
	}

	// 2. ISO date/timestamp or clock time (e.g., 2026-12-11T10:15:32.123Z,
	//    2026-12-11, 10:15:32.450).
	if isTimestamp(tok) {
		return "<TS>", true
	}

	// 3. IPv4 address with optional :port (e.g., 10.0.4.21 or 127.0.0.1:8080).
	if isIPv4(tok) {
		return "<IP>", true
	}

	// 4. Duration with unit suffix (e.g., 12.4ms, 0.03s, 450us, 450µs, 250ns).
	if isDuration(tok) {
		return "<DUR>", true
	}

	// 5. Hex address or digest (0x... or >= 8 hex chars with at least one digit
	//    so plain English words like "deadbeef"-free identifiers stay readable).
	if isHexToken(tok) {
		return "<HEX>", true
	}

	// 6. Plain numeric scalar, percentage, or byte size (e.g., 42, 3.14, 99%, 128KB).
	if isNumericToken(tok) {
		return "<NUM>", true
	}

	return "", false
}

func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < 36; i++ {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if s[i] != '-' {
				return false
			}
			continue
		}
		if !isHexByte(s[i]) {
			return false
		}
	}
	return true
}

func isTimestamp(s string) bool {
	// Matches YYYY-MM-DD[...] or HH:MM:SS[...]
	if len(s) >= 10 &&
		isASCIIDigit(s[0]) && isASCIIDigit(s[1]) && isASCIIDigit(s[2]) && isASCIIDigit(s[3]) &&
		(s[4] == '-' || s[4] == '/') &&
		isASCIIDigit(s[5]) && isASCIIDigit(s[6]) &&
		(s[7] == '-' || s[7] == '/') &&
		isASCIIDigit(s[8]) && isASCIIDigit(s[9]) {
		return true
	}
	if len(s) >= 8 &&
		isASCIIDigit(s[0]) && isASCIIDigit(s[1]) && s[2] == ':' &&
		isASCIIDigit(s[3]) && isASCIIDigit(s[4]) && s[5] == ':' &&
		isASCIIDigit(s[6]) && isASCIIDigit(s[7]) {
		return true
	}
	return false
}

func isIPv4(s string) bool {
	host := s
	if idx := strings.LastIndexByte(s, ':'); idx > 0 {
		// Allow trailing numeric :port.
		port := s[idx+1:]
		if len(port) > 0 && allDigits(port) {
			host = s[:idx]
		}
	}
	octets := 0
	partLen := 0
	for i := 0; i <= len(host); i++ {
		if i == len(host) || host[i] == '.' {
			if partLen == 0 || partLen > 3 {
				return false
			}
			octets++
			partLen = 0
			continue
		}
		if !isASCIIDigit(host[i]) {
			return false
		}
		partLen++
	}
	return octets == 4
}

func isDuration(s string) bool {
	// Must start with a digit and end with a known time unit suffix.
	if !isASCIIDigit(s[0]) {
		return false
	}
	for _, suffix := range []string{"ms", "ns", "us", "µs", "s", "m", "h"} {
		if strings.HasSuffix(s, suffix) && len(s) > len(suffix) {
			numPart := s[:len(s)-len(suffix)]
			if isDecimalNumber(numPart) {
				return true
			}
		}
	}
	return false
}

func isHexToken(s string) bool {
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		rest := s[2:]
		if len(rest) == 0 {
			return false
		}
		for i := 0; i < len(rest); i++ {
			if !isHexByte(rest[i]) {
				return false
			}
		}
		return true
	}

	// Bare hex digest (git SHA, container ID, trace ID): >= 7 chars, all hex,
	// containing at least one digit AND one hex letter so normal words/numbers
	// are classified cleanly.
	if len(s) < 7 {
		return false
	}
	hasDigit, hasAlpha := false, false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !isHexByte(c) {
			return false
		}
		if isASCIIDigit(c) {
			hasDigit = true
		} else {
			hasAlpha = true
		}
	}
	return hasDigit && hasAlpha
}

func isNumericToken(s string) bool {
	// Strip optional leading sign or '#', and optional trailing unit/percent.
	core := s
	if len(core) > 1 && (core[0] == '-' || core[0] == '+' || core[0] == '#') {
		core = core[1:]
	}
	for _, suffix := range []string{"%", "B", "KB", "MB", "GB", "KiB", "MiB", "GiB", "x"} {
		if strings.HasSuffix(core, suffix) && len(core) > len(suffix) {
			core = core[:len(core)-len(suffix)]
			break
		}
	}
	return isDecimalNumber(core)
}

func isDecimalNumber(s string) bool {
	if len(s) == 0 {
		return false
	}
	dots := 0
	digits := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isASCIIDigit(c) {
			digits++
		} else if c == '.' {
			dots++
			if dots > 1 {
				return false
			}
		} else {
			return false
		}
	}
	return digits > 0
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isASCIIDigit(s[i]) {
			return false
		}
	}
	return len(s) > 0
}

func isHexByte(b byte) bool {
	return isASCIIDigit(b) || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}
