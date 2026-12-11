package miniredis

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestBasicKVAndBinarySafety(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{Dir: dir, FsyncPolicy: FsyncAlways, ActiveTTLInterval: -1})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = eng.Close() }()

	// Binary value containing CRLF and NUL bytes must round-trip losslessly.
	binaryVal := []byte("line1\r\nline2\x00end")
	if err := eng.Set("bin:1", binaryVal, 0); err != nil {
		t.Fatalf("Set binary: %v", err)
	}
	if err := eng.Set("user:1", []byte("alice"), 0); err != nil {
		t.Fatalf("Set user:1: %v", err)
	}
	if err := eng.Set("user:2", []byte("bob"), 0); err != nil {
		t.Fatalf("Set user:2: %v", err)
	}

	got, ok, err := eng.Get("bin:1")
	if err != nil || !ok || !bytes.Equal(got, binaryVal) {
		t.Fatalf("Get(bin:1) = (%q, %v, %v), want %q", got, ok, err, binaryVal)
	}

	keys, err := eng.Keys("user:*")
	if err != nil {
		t.Fatalf("Keys: %v", err)
	}
	if strings.Join(keys, ",") != "user:1,user:2" {
		t.Fatalf("Keys(user:*) = %v, want [user:1 user:2]", keys)
	}

	deleted, err := eng.Del("user:1", "nonexistent")
	if err != nil || deleted != 1 {
		t.Fatalf("Del = (%d, %v), want (1, nil)", deleted, err)
	}

	sz, err := eng.DBSize()
	if err != nil || sz != 2 {
		t.Fatalf("DBSize = (%d, %v), want (2, nil)", sz, err)
	}

	if err := eng.FlushDB(); err != nil {
		t.Fatalf("FlushDB: %v", err)
	}
	sz, _ = eng.DBSize()
	if sz != 0 {
		t.Fatalf("DBSize after FlushDB = %d, want 0", sz)
	}
}

func TestPassiveAndActiveTTLExpiration(t *testing.T) {
	dir := t.TempDir()
	clk := NewFakeClock(time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC))

	eng, err := Open(Config{
		Dir:               dir,
		FsyncPolicy:       FsyncNo,
		Clock:             clk,
		ActiveTTLInterval: -1, // driven explicitly for deterministic assertions
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = eng.Close() }()

	_ = eng.Set("persist", []byte("forever"), 0)
	_ = eng.Set("passive", []byte("short"), 5*time.Second)
	for i := 0; i < 30; i++ {
		_ = eng.Set(fmt.Sprintf("active:%02d", i), []byte("temp"), 10*time.Second)
	}

	if pttl, _ := eng.PTTL("missing"); pttl != -2 {
		t.Fatalf("PTTL(missing) = %d, want -2", pttl)
	}
	if pttl, _ := eng.PTTL("persist"); pttl != -1 {
		t.Fatalf("PTTL(persist) = %d, want -1", pttl)
	}
	if pttl, _ := eng.PTTL("passive"); pttl != 5000 {
		t.Fatalf("PTTL(passive) = %d, want 5000", pttl)
	}

	// Advance 6s -> "passive" expires; reading it triggers passive deletion.
	clk.Advance(6 * time.Second)
	if _, ok, _ := eng.Get("passive"); ok {
		t.Fatal("expected passive key to be expired on Get")
	}
	st, _ := eng.Stats()
	if st.ExpiredPassive != 1 {
		t.Fatalf("ExpiredPassive = %d, want 1", st.ExpiredPassive)
	}

	// Advance another 5s (total 11s) -> all 30 "active:*" keys are expired.
	clk.Advance(5 * time.Second)
	expired, err := eng.ActiveExpireNow()
	if err != nil {
		t.Fatalf("ActiveExpireNow: %v", err)
	}
	if expired != 30 {
		t.Fatalf("ActiveExpireNow expired %d keys, want 30", expired)
	}

	// EXPIRE <= 0 must immediately delete an existing key.
	ok, err := eng.Expire("persist", 0)
	if err != nil || !ok {
		t.Fatalf("Expire(persist, 0) = (%v, %v), want (true, nil)", ok, err)
	}
	if exists, _ := eng.Exists("persist"); exists {
		t.Fatal("expected persist key to be deleted by EXPIRE 0")
	}
}

func TestCrashRecoveryAndDowntimeExpiration(t *testing.T) {
	dir := t.TempDir()
	clk := NewFakeClock(time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC))

	eng, err := Open(Config{Dir: dir, FsyncPolicy: FsyncAlways, Clock: clk, ActiveTTLInterval: -1})
	if err != nil {
		t.Fatalf("Open #1: %v", err)
	}
	_ = eng.Set("keep", []byte("durable"), 0)
	_ = eng.Set("short", []byte("ephemeral"), 10*time.Second)
	_ = eng.Set("long", []byte("survives"), 5*time.Minute)
	_ = eng.Set("deleted", []byte("gone"), 0)
	_, _ = eng.Del("deleted")

	// Simulate sudden SIGKILL (no graceful shutdown).
	if err := eng.SimulateCrash(nil); err != nil {
		t.Fatalf("SimulateCrash: %v", err)
	}

	// Server stays offline for 60 seconds: "short" expires during downtime.
	clk.Advance(60 * time.Second)

	eng2, err := Open(Config{Dir: dir, FsyncPolicy: FsyncAlways, Clock: clk, ActiveTTLInterval: -1})
	if err != nil {
		t.Fatalf("Open #2 (recovery): %v", err)
	}
	defer func() { _ = eng2.Close() }()

	rec := eng2.Recovery()
	if rec.ExpiredSkipped != 1 {
		t.Fatalf("ExpiredSkipped = %d, want 1", rec.ExpiredSkipped)
	}
	if val, ok, _ := eng2.Get("keep"); !ok || string(val) != "durable" {
		t.Fatalf("keep after recovery = (%q, %v), want durable", val, ok)
	}
	if _, ok, _ := eng2.Get("short"); ok {
		t.Fatal("short TTL key resurrected after downtime!")
	}
	if val, ok, _ := eng2.Get("long"); !ok || string(val) != "survives" {
		t.Fatalf("long after recovery = (%q, %v), want survives", val, ok)
	}
	if ttl, _ := eng2.TTL("long"); ttl != 240 {
		t.Fatalf("TTL(long) after 60s downtime = %d, want 240", ttl)
	}
	if _, ok, _ := eng2.Get("deleted"); ok {
		t.Fatal("deleted key resurrected after recovery")
	}
}

func TestCrashRecoveryTornTailRepair(t *testing.T) {
	// Valid frame whose bytes we can truncate or corrupt to simulate real SIGKILL tail damage.
	fullFrame := encodeFrame(Record{Op: OpSet, Key: "victim", Value: []byte("uncommitted-write")})
	badCRCFrame := append([]byte(nil), fullFrame...)
	badCRCFrame[len(badCRCFrame)-1] ^= 0xFF // flip last byte of trailing frame

	cases := []struct {
		name string
		tail []byte
	}{
		{name: "truncated-2-byte-length-prefix", tail: fullFrame[:2]},
		{name: "truncated-mid-payload", tail: fullFrame[:14]},
		{name: "corrupted-crc-trailing-frame", tail: badCRCFrame},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			eng, err := Open(Config{Dir: dir, FsyncPolicy: FsyncAlways, ActiveTTLInterval: -1})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			_ = eng.Set("k1", []byte("v1"), 0)
			_ = eng.Set("k2", []byte("v2"), 0)

			if err := eng.SimulateCrash(tc.tail); err != nil {
				t.Fatalf("SimulateCrash: %v", err)
			}

			eng2, err := Open(Config{Dir: dir, FsyncPolicy: FsyncAlways, ActiveTTLInterval: -1})
			if err != nil {
				t.Fatalf("Open recovery failed on %s: %v", tc.name, err)
			}
			defer func() { _ = eng2.Close() }()

			rec := eng2.Recovery()
			if !rec.TornTailRepaired {
				t.Fatalf("expected TornTailRepaired=true for %s", tc.name)
			}
			if rec.TruncatedBytes != int64(len(tc.tail)) {
				t.Fatalf("TruncatedBytes = %d, want %d", rec.TruncatedBytes, len(tc.tail))
			}
			if v, ok, _ := eng2.Get("k1"); !ok || string(v) != "v1" {
				t.Fatalf("k1 lost after tail repair: (%q, %v)", v, ok)
			}
			if v, ok, _ := eng2.Get("k2"); !ok || string(v) != "v2" {
				t.Fatalf("k2 lost after tail repair: (%q, %v)", v, ok)
			}
			if _, ok, _ := eng2.Get("victim"); ok {
				t.Fatal("torn trailing write should not have been applied")
			}

			// Verify subsequent writes after tail truncation succeed cleanly.
			if err := eng2.Set("k3", []byte("after-repair"), 0); err != nil {
				t.Fatalf("Set after repair: %v", err)
			}
		})
	}
}

func TestMidLogCorruptionFailsFast(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{Dir: dir, FsyncPolicy: FsyncAlways, ActiveTTLInterval: -1})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = eng.Set("first", []byte("alpha"), 0)
	_ = eng.Set("second", []byte("beta"), 0)
	_ = eng.Set("third", []byte("gamma"), 0)
	_ = eng.Close()

	// Flip a byte inside the FIRST record's body (well before EOF).
	walPath := filepath.Join(dir, walFileName)
	raw, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	raw[walHeaderSize+10] ^= 0xFF
	if err := os.WriteFile(walPath, raw, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	_, err = Open(Config{Dir: dir, FsyncPolicy: FsyncAlways, ActiveTTLInterval: -1})
	if !errors.Is(err, ErrCorruptWAL) {
		t.Fatalf("Open on mid-log corruption = %v, want ErrCorruptWAL", err)
	}
}

func TestOnlineAtomicCompactionWithConcurrentWrites(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{Dir: dir, FsyncPolicy: FsyncNo, ActiveTTLInterval: -1})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Bloat the WAL with 300 overwrites of 5 keys.
	for i := 0; i < 300; i++ {
		_ = eng.Set(fmt.Sprintf("hot:%d", i%5), []byte(fmt.Sprintf("val-%d", i)), 0)
	}
	// Add and delete transient keys.
	for i := 0; i < 50; i++ {
		k := fmt.Sprintf("trash:%d", i)
		_ = eng.Set(k, []byte("delete-me"), 0)
		_, _ = eng.Del(k)
	}

	// Launch concurrent writes while compaction runs so delta buffering is exercised.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			_ = eng.Set(fmt.Sprintf("during:%d", i), []byte("must-survive"), 0)
		}
	}()

	res, err := eng.Compact()
	wg.Wait()
	if err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if res.NewBytes >= res.OldBytes {
		t.Fatalf("expected WAL shrinkage: old=%d new=%d", res.OldBytes, res.NewBytes)
	}

	_ = eng.Close()

	// Reopen from the compacted WAL and verify every hot + concurrent key survived.
	eng2, err := Open(Config{Dir: dir, FsyncPolicy: FsyncNo, ActiveTTLInterval: -1})
	if err != nil {
		t.Fatalf("Open after compact: %v", err)
	}
	defer func() { _ = eng2.Close() }()

	for i := 0; i < 5; i++ {
		if _, ok, _ := eng2.Get(fmt.Sprintf("hot:%d", i)); !ok {
			t.Fatalf("missing hot:%d after compaction recovery", i)
		}
	}
	for i := 0; i < 40; i++ {
		if v, ok, _ := eng2.Get(fmt.Sprintf("during:%d", i)); !ok || string(v) != "must-survive" {
			t.Fatalf("missing concurrent write during:%d after compaction recovery", i)
		}
	}
}

func TestRESP2TCPServerAndPipelining(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{Dir: dir, FsyncPolicy: FsyncNo, ActiveTTLInterval: -1})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = eng.Close() }()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	srv := NewServer(eng)
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial: %v", err)
	}
	defer func() { _ = conn.Close() }()

	// Send 4 pipelined commands in one write (including a value containing \r\n).
	pipeline := "" +
		"*1\r\n$4\r\nPING\r\n" +
		"*5\r\n$3\r\nSET\r\n$3\r\nmsg\r\n$11\r\nhello\r\nline\r\n$2\r\nEX\r\n$2\r\n60\r\n" +
		"*2\r\n$3\r\nGET\r\n$3\r\nmsg\r\n" +
		"QUIT\r\n"
	if _, err := conn.Write([]byte(pipeline)); err != nil {
		t.Fatalf("conn.Write: %v", err)
	}

	r := bufio.NewReader(conn)
	readLine := func() string {
		t.Helper()
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("ReadString: %v", err)
		}
		return line
	}

	if got := readLine(); got != "+PONG\r\n" {
		t.Fatalf("reply #1 = %q, want +PONG\\r\\n", got)
	}
	if got := readLine(); got != "+OK\r\n" {
		t.Fatalf("reply #2 = %q, want +OK\\r\\n", got)
	}
	if got := readLine(); got != "$11\r\n" {
		t.Fatalf("reply #3 header = %q, want $11\\r\\n", got)
	}
	payload := make([]byte, 13) // 11 bytes + \r\n
	if _, err := r.Read(payload); err != nil {
		t.Fatalf("read bulk payload: %v", err)
	}
	if string(payload) != "hello\r\nline\r\n" {
		t.Fatalf("reply #3 payload = %q, want hello\\r\\nline\\r\\n", string(payload))
	}
	if got := readLine(); got != "+OK\r\n" {
		t.Fatalf("reply #4 (QUIT) = %q, want +OK\\r\\n", got)
	}
}

func TestConcurrentClientsRaceStress(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{Dir: dir, FsyncPolicy: FsyncEverySec, FsyncInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = eng.Close() }()

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				k := fmt.Sprintf("worker:%d:%d", id, i%8)
				_ = eng.Set(k, []byte("payload"), 200*time.Millisecond)
				_, _, _ = eng.Get(k)
				_, _ = eng.TTL(k)
				if i%15 == 0 {
					_, _ = eng.Del(k)
				}
			}
		}(g)
	}

	// Trigger compaction mid-flight alongside 16 concurrent client goroutines.
	_, err = eng.Compact()
	if err != nil && !errors.Is(err, ErrCompactionInProgress) {
		t.Fatalf("Compact during stress: %v", err)
	}
	wg.Wait()
}

// --- Micro-benchmarks illustrating the durability-vs-throughput trade-off ---

func benchmarkSetPolicy(b *testing.B, policy FsyncPolicy) {
	dir := b.TempDir()
	eng, err := Open(Config{Dir: dir, FsyncPolicy: policy, ActiveTTLInterval: -1})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer func() { _ = eng.Close() }()

	val := []byte("benchmark-payload-value-0123456789")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := eng.Set(fmt.Sprintf("k:%d", i%1024), val, 0); err != nil {
			b.Fatalf("Set: %v", err)
		}
	}
}

func BenchmarkSetFsyncNo(b *testing.B)       { benchmarkSetPolicy(b, FsyncNo) }
func BenchmarkSetFsyncEverySec(b *testing.B) { benchmarkSetPolicy(b, FsyncEverySec) }
func BenchmarkSetFsyncAlways(b *testing.B)   { benchmarkSetPolicy(b, FsyncAlways) }

func BenchmarkGet(b *testing.B) {
	dir := b.TempDir()
	eng, err := Open(Config{Dir: dir, FsyncPolicy: FsyncNo, ActiveTTLInterval: -1})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer func() { _ = eng.Close() }()

	_ = eng.Set("hot", []byte("value-12345"), 0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok, err := eng.Get("hot"); err != nil || !ok {
			b.Fatalf("Get: ok=%v err=%v", ok, err)
		}
	}
}

func BenchmarkWALReplay10k(b *testing.B) {
	dir := b.TempDir()
	eng, err := Open(Config{Dir: dir, FsyncPolicy: FsyncNo, ActiveTTLInterval: -1})
	if err != nil {
		b.Fatalf("Open seed: %v", err)
	}
	val := []byte("replay-payload-0123456789")
	for i := 0; i < 10_000; i++ {
		_ = eng.Set(fmt.Sprintf("key:%05d", i), val, 0)
	}
	_ = eng.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		reopened, err := Open(Config{Dir: dir, FsyncPolicy: FsyncNo, ActiveTTLInterval: -1})
		if err != nil {
			b.Fatalf("Open replay: %v", err)
		}
		_ = reopened.Close()
	}
}
