package tokenproxy

import "unicode/utf8"

// ============================================================================
// CALIBRATED ZERO-DEPENDENCY TOKEN ESTIMATOR
// ============================================================================
//
// WHY NOT `len(s) / 4`?
//   The popular `chars / 4` rule of thumb holds roughly for English prose,
//   where average words are ~4.2 characters per Byte-Pair Encoding (BPE) token.
//   CLI logs, Go stack traces, diffs, and JSON are punctuation-heavy: symbols
//   like `{`, `}`, `(`, `)`, `:`, `"`, and `/` often emit 1 token each, pulling
//   real ratios closer to ~3.0–3.4 chars/token.
//
// WHY NOT EMBED A FULL BPE TABLE?
//   Full BPE vocabularies (such as o200k_base or cl100k_base) add 2–5 MiB of
//   embedded tables and differ across model families (OpenAI vs Anthropic vs
//   Gemini). A CLI output proxy only needs a fast, deterministic budget signal
//   that tracks within ~5–10% of modern BPE tokenizers at hundreds of MB/s.
//
// MODELING MODERN BPE (o200k_base / Claude BPE) IN ONE PASS:
//   - Identifier/word runs: ~1 token per 4 chars, plus splits on camelCase
//     transitions (`parseJSON` -> `parse` + `JSON`) and `_`.
//   - Digit runs: BPE merges digits in 1–3 digit chunks (`(digits + 2) / 3`).
//   - Repeated punctuation (`---`, `===`): merges ~3 chars/token.
//   - Isolated syntax symbols (`{`, `}`, `(`, `)`, `:`, `,`): ~1 token each.
//   - Indentation spaces: BPE merges runs of 2/4/8 spaces (~4 spaces/token).
//   - Newlines: 1 token per line break.
//   - Non-ASCII UTF-8 runes: 1 token for 2-byte runes, 2 for 3–4-byte runes.

// EstimateTokens returns a fast, zero-allocation BPE token estimate for s.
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
			// Collapse horizontal whitespace runs: BPE vocabularies include
			// dedicated multi-space tokens ("  ", "    ", "        ").
			start := i
			for i < n && (s[i] == ' ' || s[i] == '\t' || s[i] == '\r') {
				i++
			}
			run := i - start
			// Leading single space before a word usually merges into the word
			// token in BPE (" the"), so only charge for multi-space runs.
			if run > 1 {
				tokens += (run + 3) / 4
			}

		case isASCIILetter(b):
			// Consume an ASCII word segment, breaking on camelCase boundaries
			// so long identifiers like `IdempotencyConflictError` count fairly.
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
			// Modern BPE tokenizers merge 1–3 consecutive digits into one token.
			start := i
			for i < n && isASCIIDigit(s[i]) {
				i++
			}
			run := i - start
			tokens += (run + 2) / 3

		case b < 0x80:
			// ASCII punctuation/operator. Identical repeated characters like
			// "======" or "------" merge in BPE; distinct syntax chars do not.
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
			// Multi-byte UTF-8 rune (box-drawing chars, emojis, CJK, accents).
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
