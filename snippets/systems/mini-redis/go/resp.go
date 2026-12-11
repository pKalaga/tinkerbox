package miniredis

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const (
	maxRESPArrayArgs  = 1024
	maxRESPBulkLength = 16 << 20 // 16 MiB defensive limit per argument
)

// RESPReader parses Redis Serialization Protocol v2 (RESP2) requests from a
// buffered stream. It supports both:
//   - Binary-safe RESP2 arrays: *3\r\n$3\r\nSET\r\n$1\r\nk\r\n$3\r\nv\r\n
//   - Inline commands (for telnet/nc debugging): SET k v\r\n
type RESPReader struct {
	r *bufio.Reader
}

// NewRESPReader wraps r in a buffered RESP2 reader.
func NewRESPReader(r io.Reader) *RESPReader {
	if br, ok := r.(*bufio.Reader); ok {
		return &RESPReader{r: br}
	}
	return &RESPReader{r: bufio.NewReaderSize(r, 16*1024)}
}

// Buffered reports unread bytes already buffered (used for pipelined flush batching).
func (rr *RESPReader) Buffered() int {
	return rr.r.Buffered()
}

// ReadCommand reads the next client command as a slice of binary-safe arguments.
func (rr *RESPReader) ReadCommand() ([][]byte, error) {
	for {
		b, err := rr.r.Peek(1)
		if err != nil {
			return nil, err
		}

		// Standard RESP2 array frame starts with '*'.
		if b[0] == '*' {
			return rr.readArray()
		}

		// Otherwise parse an inline command line (skipping blank CRLF keepalives).
		line, err := rr.readLine()
		if err != nil {
			return nil, err
		}
		trimmed := strings.TrimSpace(string(line))
		if trimmed == "" {
			continue
		}
		fields := splitInlineArgs(trimmed)
		args := make([][]byte, len(fields))
		for i, f := range fields {
			args[i] = []byte(f)
		}
		return args, nil
	}
}

func (rr *RESPReader) readArray() ([][]byte, error) {
	line, err := rr.readLine()
	if err != nil {
		return nil, err
	}
	if len(line) < 2 || line[0] != '*' {
		return nil, errors.New("ERR protocol error: expected array '*'")
	}
	count, err := strconv.Atoi(string(line[1:]))
	if err != nil || count < 0 || count > maxRESPArrayArgs {
		return nil, fmt.Errorf("ERR protocol error: invalid multibulk length %q", string(line[1:]))
	}

	args := make([][]byte, count)
	for i := 0; i < count; i++ {
		bulkHeader, err := rr.readLine()
		if err != nil {
			return nil, err
		}
		if len(bulkHeader) < 2 || bulkHeader[0] != '$' {
			return nil, errors.New("ERR protocol error: expected bulk string '$'")
		}
		n, err := strconv.Atoi(string(bulkHeader[1:]))
		if err != nil || n < 0 || n > maxRESPBulkLength {
			return nil, fmt.Errorf("ERR protocol error: invalid bulk length %q", string(bulkHeader[1:]))
		}

		// Read exact byte count + trailing "\r\n" so embedded CR/LF/NUL bytes survive intact.
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(rr.r, buf); err != nil {
			return nil, err
		}
		if buf[n] != '\r' || buf[n+1] != '\n' {
			return nil, errors.New("ERR protocol error: bulk string missing CRLF terminator")
		}
		args[i] = buf[:n]
	}
	return args, nil
}

func (rr *RESPReader) readLine() ([]byte, error) {
	line, err := rr.r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	line = bytes.TrimSuffix(line, []byte("\n"))
	line = bytes.TrimSuffix(line, []byte("\r"))
	return line, nil
}

// RESPWriter writes RESP2 wire responses into a buffered writer.
type RESPWriter struct {
	w *bufio.Writer
}

// NewRESPWriter wraps w in a buffered RESP2 writer.
func NewRESPWriter(w io.Writer) *RESPWriter {
	if bw, ok := w.(*bufio.Writer); ok {
		return &RESPWriter{w: bw}
	}
	return &RESPWriter{w: bufio.NewWriterSize(w, 16*1024)}
}

// Flush writes buffered RESP2 replies to the underlying stream.
func (rw *RESPWriter) Flush() error {
	return rw.w.Flush()
}

// WriteSimpleString writes +<msg>\r\n.
func (rw *RESPWriter) WriteSimpleString(msg string) error {
	_, err := fmt.Fprintf(rw.w, "+%s\r\n", msg)
	return err
}

// WriteError writes -<msg>\r\n.
func (rw *RESPWriter) WriteError(msg string) error {
	clean := strings.ReplaceAll(msg, "\r", " ")
	clean = strings.ReplaceAll(clean, "\n", " ")
	_, err := fmt.Fprintf(rw.w, "-%s\r\n", clean)
	return err
}

// WriteInteger writes :<n>\r\n.
func (rw *RESPWriter) WriteInteger(n int64) error {
	_, err := fmt.Fprintf(rw.w, ":%d\r\n", n)
	return err
}

// WriteBulkBytes writes $<len>\r\n<bytes>\r\n.
func (rw *RESPWriter) WriteBulkBytes(b []byte) error {
	if _, err := fmt.Fprintf(rw.w, "$%d\r\n", len(b)); err != nil {
		return err
	}
	if _, err := rw.w.Write(b); err != nil {
		return err
	}
	_, err := rw.w.WriteString("\r\n")
	return err
}

// WriteNullBulk writes $-1\r\n (Redis nil reply).
func (rw *RESPWriter) WriteNullBulk() error {
	_, err := rw.w.WriteString("$-1\r\n")
	return err
}

// WriteStringArray writes *<len>\r\n followed by each element as a bulk string.
func (rw *RESPWriter) WriteStringArray(items []string) error {
	if _, err := fmt.Fprintf(rw.w, "*%d\r\n", len(items)); err != nil {
		return err
	}
	for _, s := range items {
		if err := rw.WriteBulkBytes([]byte(s)); err != nil {
			return err
		}
	}
	return nil
}

// splitInlineArgs parses simple shell-like quoted arguments for inline commands
// and the HTML lab command console (e.g., `SET greeting "hello world" EX 10`).
func splitInlineArgs(input string) []string {
	var args []string
	var cur strings.Builder
	inQuote := byte(0)
	escaped := false

	for i := 0; i < len(input); i++ {
		ch := input[i]
		if escaped {
			cur.WriteByte(ch)
			escaped = false
			continue
		}
		if ch == '\\' && inQuote != '\'' {
			escaped = true
			continue
		}
		if inQuote != 0 {
			if ch == inQuote {
				inQuote = 0
			} else {
				cur.WriteByte(ch)
			}
			continue
		}
		if ch == '"' || ch == '\'' {
			inQuote = ch
			continue
		}
		if ch == ' ' || ch == '\t' {
			if cur.Len() > 0 {
				args = append(args, cur.String())
				cur.Reset()
			}
			continue
		}
		cur.WriteByte(ch)
	}
	if cur.Len() > 0 {
		args = append(args, cur.String())
	}
	return args
}

// ParseCommandLine splits a human-typed command string into byte arguments.
func ParseCommandLine(line string) [][]byte {
	parts := splitInlineArgs(strings.TrimSpace(line))
	args := make([][]byte, len(parts))
	for i, p := range parts {
		args[i] = []byte(p)
	}
	return args
}
