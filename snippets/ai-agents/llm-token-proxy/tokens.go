package tokenproxy

import "unicode/utf8"

// EstimateTokens estimates byte-pair encoding (BPE) tokens without allocations.
// It weights words, digits, punctuation, and whitespace separately because logs
// contain more syntax than prose. It does not use a model's vocabulary or
// guarantee billing accuracy.
func EstimateTokens(s string) int {
	if len(s) == 0 {
		return 0
	}

	tokens := 0
	n := len(s)

	for i := 0; i < n; {
		b := s[i]

		switch {
		case b == '\n':
			tokens++
			i++

		case b == ' ' || b == '\t' || b == '\r':
			start := i
			for i < n && (s[i] == ' ' || s[i] == '\t' || s[i] == '\r') {
				i++
			}
			run := i - start
			// Approximate merged indentation; do not charge for a single space.
			if run > 1 {
				tokens += (run + 3) / 4
			}

		case isASCIILetter(b):
			// Split camelCase so long identifiers do not count as one word.
			start := i
			prevLower := b >= 'a' && b <= 'z'
			i++
			for i < n && isASCIILetter(s[i]) {
				currUpper := s[i] >= 'A' && s[i] <= 'Z'
				if prevLower && currUpper {
					break
				}
				prevLower = s[i] >= 'a' && s[i] <= 'z'
				i++
			}
			run := i - start
			tokens += (run + 3) / 4

		case isASCIIDigit(b):
			// Approximate one token per three digits.
			start := i
			for i < n && isASCIIDigit(s[i]) {
				i++
			}
			run := i - start
			tokens += (run + 2) / 3

		case b < 0x80:
			// Approximate merged punctuation runs, such as "------".
			start := i
			for i < n && s[i] == b {
				i++
			}
			run := i - start
			if run >= 3 {
				tokens += (run + 2) / 3
			} else {
				tokens++
			}

		default:
			// Approximate non-ASCII token cost from UTF-8 width.
			_, size := utf8.DecodeRuneInString(s[i:])
			if size <= 2 {
				tokens++
			} else {
				tokens += 2
			}
			i += size
		}
	}

	if tokens == 0 {
		return 1
	}
	return tokens
}

func isASCIILetter(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func isASCIIDigit(b byte) bool {
	return b >= '0' && b <= '9'
}
