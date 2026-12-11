package miniredis

import (
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Server exposes an Engine over TCP speaking Redis RESP2.
// Each TCP connection runs in its own goroutine, reads pipelined commands,
// submits them to the single-writer Engine actor, and writes RESP2 replies.
type Server struct {
	engine *Engine
	ln     net.Listener

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
	wg     sync.WaitGroup
}

// NewServer wraps an open Engine with a RESP2 TCP frontend.
func NewServer(engine *Engine) *Server {
	return &Server{
		engine: engine,
		conns:  make(map[net.Conn]struct{}),
	}
}

// ListenAndServe binds addr (for example ":6380" or "127.0.0.1:0") and accepts
// RESP2 client connections until Close is called.
func (s *Server) ListenAndServe(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Serve accepts connections on an existing net.Listener.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = ln.Close()
		return net.ErrClosed
	}
	s.ln = ln
	s.mu.Unlock()

	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return nil
			}
			return err
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return nil
		}
		s.conns[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()

		go s.handleConn(conn)
	}
}

// Addr returns the listener's bound network address, or nil if not listening.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// Close stops accepting new connections, closes active client sockets, and waits
// for every connection goroutine to exit cleanly.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	ln := s.ln
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()

	var err error
	if ln != nil {
		err = ln.Close()
	}
	s.wg.Wait()
	return err
}

func (s *Server) handleConn(conn net.Conn) {
	defer func() {
		_ = conn.Close()
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		s.wg.Done()
	}()

	reader := NewRESPReader(conn)
	writer := NewRESPWriter(conn)

	for {
		args, err := reader.ReadCommand()
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				_ = writer.WriteError(err.Error())
				_ = writer.Flush()
			}
			return
		}
		if len(args) == 0 {
			continue
		}

		quit := DispatchRESP(s.engine, args, writer)

		// Pipelining optimization: if another command is already buffered in the
		// TCP receive buffer, keep batching replies before calling Flush().
		if quit || reader.Buffered() == 0 {
			if err := writer.Flush(); err != nil {
				return
			}
		}
		if quit {
			return
		}
	}
}

// DispatchRESP executes a parsed RESP2 command against engine and writes the
// RESP2 response to w. Returns true if the client issued QUIT.
func DispatchRESP(engine *Engine, args [][]byte, w *RESPWriter) bool {
	cmd := strings.ToUpper(string(args[0]))

	switch cmd {
	case "PING":
		if len(args) > 1 {
			_ = w.WriteBulkBytes(args[1])
		} else {
			_ = w.WriteSimpleString("PONG")
		}

	case "COMMAND":
		// redis-cli sends `COMMAND DOCS` on startup; returning an empty array
		// lets redis-cli connect cleanly without warnings.
		_ = w.WriteStringArray(nil)

	case "QUIT":
		_ = w.WriteSimpleString("OK")
		return true

	case "SET":
		// Syntax: SET key value [EX seconds | PX milliseconds]
		if len(args) != 3 && len(args) != 5 {
			_ = w.WriteError("ERR wrong number of arguments for 'set' command")
			return false
		}
		var ttl time.Duration
		if len(args) == 5 {
			opt := strings.ToUpper(string(args[3]))
			n, err := strconv.ParseInt(string(args[4]), 10, 64)
			if err != nil || n <= 0 {
				_ = w.WriteError("ERR invalid expire time in 'set' command")
				return false
			}
			switch opt {
			case "EX":
				ttl = time.Duration(n) * time.Second
			case "PX":
				ttl = time.Duration(n) * time.Millisecond
			default:
				_ = w.WriteError("ERR syntax error")
				return false
			}
		}
		if err := engine.Set(string(args[1]), args[2], ttl); err != nil {
			_ = w.WriteError(err.Error())
			return false
		}
		_ = w.WriteSimpleString("OK")

	case "GET":
		if len(args) != 2 {
			_ = w.WriteError("ERR wrong number of arguments for 'get' command")
			return false
		}
		val, ok, err := engine.Get(string(args[1]))
		if err != nil {
			_ = w.WriteError(err.Error())
			return false
		}
		if !ok {
			_ = w.WriteNullBulk()
		} else {
			_ = w.WriteBulkBytes(val)
		}

	case "DEL":
		if len(args) < 2 {
			_ = w.WriteError("ERR wrong number of arguments for 'del' command")
			return false
		}
		keys := make([]string, len(args)-1)
		for i := 1; i < len(args); i++ {
			keys[i-1] = string(args[i])
		}
		n, err := engine.Del(keys...)
		if err != nil {
			_ = w.WriteError(err.Error())
			return false
		}
		_ = w.WriteInteger(n)

	case "EXISTS":
		if len(args) != 2 {
			_ = w.WriteError("ERR wrong number of arguments for 'exists' command")
			return false
		}
		ok, err := engine.Exists(string(args[1]))
		if err != nil {
			_ = w.WriteError(err.Error())
			return false
		}
		if ok {
			_ = w.WriteInteger(1)
		} else {
			_ = w.WriteInteger(0)
		}

	case "EXPIRE", "PEXPIRE":
		if len(args) != 3 {
			_ = w.WriteError(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(cmd)))
			return false
		}
		n, err := strconv.ParseInt(string(args[2]), 10, 64)
		if err != nil {
			_ = w.WriteError("ERR value is not an integer or out of range")
			return false
		}
		unit := time.Second
		if cmd == "PEXPIRE" {
			unit = time.Millisecond
		}
		ok, err := engine.Expire(string(args[1]), time.Duration(n)*unit)
		if err != nil {
			_ = w.WriteError(err.Error())
			return false
		}
		if ok {
			_ = w.WriteInteger(1)
		} else {
			_ = w.WriteInteger(0)
		}

	case "TTL":
		if len(args) != 2 {
			_ = w.WriteError("ERR wrong number of arguments for 'ttl' command")
			return false
		}
		sec, err := engine.TTL(string(args[1]))
		if err != nil {
			_ = w.WriteError(err.Error())
			return false
		}
		_ = w.WriteInteger(sec)

	case "PTTL":
		if len(args) != 2 {
			_ = w.WriteError("ERR wrong number of arguments for 'pttl' command")
			return false
		}
		ms, err := engine.PTTL(string(args[1]))
		if err != nil {
			_ = w.WriteError(err.Error())
			return false
		}
		_ = w.WriteInteger(ms)

	case "KEYS":
		pattern := "*"
		if len(args) == 2 {
			pattern = string(args[1])
		} else if len(args) > 2 {
			_ = w.WriteError("ERR wrong number of arguments for 'keys' command")
			return false
		}
		keys, err := engine.Keys(pattern)
		if err != nil {
			_ = w.WriteError(err.Error())
			return false
		}
		_ = w.WriteStringArray(keys)

	case "DBSIZE":
		n, err := engine.DBSize()
		if err != nil {
			_ = w.WriteError(err.Error())
			return false
		}
		_ = w.WriteInteger(n)

	case "FLUSHDB":
		if err := engine.FlushDB(); err != nil {
			_ = w.WriteError(err.Error())
			return false
		}
		_ = w.WriteSimpleString("OK")

	case "COMPACT", "BGREWRITEAOF":
		res, err := engine.Compact()
		if err != nil {
			_ = w.WriteError(err.Error())
			return false
		}
		_ = w.WriteSimpleString(fmt.Sprintf(
			"COMPACTED keys=%d delta=%d bytes=%d->%d",
			res.KeysWritten, res.DeltaRecords, res.OldBytes, res.NewBytes,
		))

	case "INFO":
		st, err := engine.Stats()
		if err != nil {
			_ = w.WriteError(err.Error())
			return false
		}
		info := fmt.Sprintf(
			"# Mini-Redis\r\nkeys:%d\r\nexpiring_keys:%d\r\nwal_size_bytes:%d\r\nfsync_policy:%s\r\n"+
				"commands_total:%d\r\nhits:%d\r\nmisses:%d\r\nexpired_passive:%d\r\nexpired_active:%d\r\n"+
				"compactions:%d\r\nreplayed_records:%d\r\ntorn_tail_repaired:%t\r\n",
			st.Keys, st.ExpiringKeys, st.WALSizeBytes, st.FsyncPolicy,
			st.CommandsTotal, st.Hits, st.Misses, st.ExpiredPassive, st.ExpiredActive,
			st.Compactions, st.Recovery.RecordsReplayed, st.Recovery.TornTailRepaired,
		)
		_ = w.WriteBulkBytes([]byte(info))

	default:
		_ = w.WriteError(fmt.Sprintf("ERR unknown command '%s'", cmd))
	}
	return false
}
