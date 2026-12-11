package miniredis

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

// Binary WAL wire format (shared byte-for-byte with mini_redis.py):
//
// File Header (8 bytes):
//   [0..6]  ASCII magic "MREDWAL" (rejects non-WAL files immediately)
//   [7]     Format version byte (0x01)
//
// Record Frame (big-endian):
//   [0..3]    FrameLen   uint32  Byte length of (CRC32 + Body)
//   [4..7]    CRC32      uint32  IEEE CRC32 over Body
//   [8]       Op         uint8   1=SET, 2=DEL, 3=EXPIRE, 4=FLUSH
//   [9..16]   ExpireAtMs int64   0=persistent, >0=absolute Unix epoch ms
//   [17..20]  KeyLen     uint32  Byte length of Key
//   [21..24]  ValLen     uint32  Byte length of Val
//   [25..]    Key        []byte
//   [..]      Val        []byte
//
// Why store ExpireAtMs as an absolute Unix timestamp instead of relative TTL?
// If a server writes "SET k v EX 30" and stays down for 5 minutes before
// restarting, replaying relative "30s" would resurrect a dead key. Storing
// absolute epoch milliseconds makes crash recovery idempotent across downtime.

const (
	walMagic   = "MREDWAL"
	walVersion = byte(1)

	walHeaderSize = 8  // 7-byte magic + 1-byte version
	walBodyFixed  = 17 // 1 (op) + 8 (expireAtMs) + 4 (keyLen) + 4 (valLen)
	walMinFrame   = 4 + walBodyFixed
	walMaxFrame   = 64 << 20 // 64 MiB defensive cap against corrupted lengths

	walFileName        = "wal.log"
	walCompactTempName = "wal.log.compact.tmp"
)

// OpCode identifies the mutation stored in a WAL frame.
type OpCode byte

const (
	OpSet    OpCode = 1
	OpDel    OpCode = 2
	OpExpire OpCode = 3
	OpFlush  OpCode = 4
)

// String returns the Redis-like mnemonic for an OpCode.
func (op OpCode) String() string {
	switch op {
	case OpSet:
		return "SET"
	case OpDel:
		return "DEL"
	case OpExpire:
		return "EXPIRE"
	case OpFlush:
		return "FLUSH"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", byte(op))
	}
}

// FsyncPolicy controls the durability-vs-throughput trade-off on WAL writes.
// Mirrors Redis appendfsync semantics:
//   - FsyncAlways:   fsync every mutation (~0 data loss, highest latency)
//   - FsyncEverySec: fsync on a 1-second background tick (<=1s RPO, high throughput)
//   - FsyncNo:       rely on OS page cache flush (fastest, loses OS-buffered writes on power loss)
type FsyncPolicy int

const (
	FsyncAlways FsyncPolicy = iota
	FsyncEverySec
	FsyncNo
)

// String returns the canonical policy name.
func (p FsyncPolicy) String() string {
	switch p {
	case FsyncAlways:
		return "always"
	case FsyncEverySec:
		return "everysec"
	case FsyncNo:
		return "no"
	default:
		return "unknown"
	}
}

// ParseFsyncPolicy converts a CLI/config string ("always", "everysec", "no") into FsyncPolicy.
func ParseFsyncPolicy(s string) (FsyncPolicy, error) {
	switch s {
	case "always":
		return FsyncAlways, nil
	case "everysec", "":
		return FsyncEverySec, nil
	case "no":
		return FsyncNo, nil
	default:
		return FsyncEverySec, fmt.Errorf("invalid fsync policy %q (expected always, everysec, or no)", s)
	}
}

var (
	// ErrInvalidWALHeader indicates the WAL file does not start with "MREDWAL\x01".
	ErrInvalidWALHeader = errors.New("miniredis: invalid WAL file header or unsupported version")

	// ErrCorruptWAL indicates a checksum or framing error in the MIDDLE of the log.
	// Unlike a trailing torn write (expected after SIGKILL), mid-log corruption means
	// bit-rot or storage damage—failing fast prevents silent data loss.
	ErrCorruptWAL = errors.New("miniredis: corrupt WAL record detected before end of file")
)

// Record represents a single decoded WAL mutation.
type Record struct {
	Op         OpCode
	ExpireAtMs int64
	Key        string
	Value      []byte
}

// RecoveryReport summarizes what happened when opening and replaying a WAL file.
type RecoveryReport struct {
	RecordsReplayed  int   `json:"records_replayed"`
	ExpiredSkipped   int   `json:"expired_skipped"`
	TornTailRepaired bool  `json:"torn_tail_repaired"`
	TruncatedBytes   int64 `json:"truncated_bytes"`
	ValidBytes       int64 `json:"valid_bytes"`
}

// WALFrameInfo describes an on-disk binary WAL frame for diagnostics and the HTML lab.
type WALFrameInfo struct {
	Offset     int64  `json:"offset"`
	Length     uint32 `json:"length"`
	CRC32Hex   string `json:"crc32"`
	Op         string `json:"op"`
	Key        string `json:"key"`
	Value      string `json:"value"`
	ExpireAtMs int64  `json:"expire_at_ms"`
	HexPreview string `json:"hex_preview"`
	Valid      bool   `json:"valid"`
	Error      string `json:"error,omitempty"`
}

// WAL manages an append-only, CRC32-framed binary Write-Ahead Log on disk.
// All mutating methods are called exclusively from the Engine's single-writer
// actor goroutine, so WAL itself needs no internal mutex.
type WAL struct {
	dir    string
	path   string
	policy FsyncPolicy
	file   *os.File
	size   int64
	dirty  bool // true when writes have occurred since the last fsync
}

// OpenWAL opens (or initializes) wal.log inside dir, replays every valid frame
// into replayFn, and repairs a trailing torn write if the process crashed mid-append.
func OpenWAL(dir string, policy FsyncPolicy, replayFn func(Record)) (*WAL, RecoveryReport, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, RecoveryReport{}, fmt.Errorf("create data dir: %w", err)
	}

	// Clean up any leftover temp file from a crash that happened during compaction.
	// Because atomic rename had not completed yet, wal.log remains the authoritative state.
	_ = os.Remove(filepath.Join(dir, walCompactTempName))

	walPath := filepath.Join(dir, walFileName)
	f, err := os.OpenFile(walPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, RecoveryReport{}, fmt.Errorf("open WAL: %w", err)
	}

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, RecoveryReport{}, fmt.Errorf("stat WAL: %w", err)
	}

	var report RecoveryReport
	fileSize := info.Size()

	if fileSize == 0 {
		// Brand-new WAL: write the 8-byte magic header and fsync both the file
		// and its parent directory so the new directory entry survives power loss.
		if err := writeWALHeader(f); err != nil {
			_ = f.Close()
			return nil, RecoveryReport{}, err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, RecoveryReport{}, fmt.Errorf("sync new WAL header: %w", err)
		}
		if err := syncDir(dir); err != nil {
			_ = f.Close()
			return nil, RecoveryReport{}, err
		}
		report.ValidBytes = walHeaderSize
		return &WAL{
			dir:    dir,
			path:   walPath,
			policy: policy,
			file:   f,
			size:   walHeaderSize,
		}, report, nil
	}

	// Existing WAL: validate the 8-byte header first.
	if fileSize < walHeaderSize {
		_ = f.Close()
		return nil, RecoveryReport{}, fmt.Errorf("%w: file shorter than %d-byte header (%d bytes)", ErrInvalidWALHeader, walHeaderSize, fileSize)
	}
	header := make([]byte, walHeaderSize)
	if _, err := io.ReadFull(f, header); err != nil {
		_ = f.Close()
		return nil, RecoveryReport{}, fmt.Errorf("read WAL header: %w", err)
	}
	if string(header[:7]) != walMagic || header[7] != walVersion {
		_ = f.Close()
		return nil, RecoveryReport{}, fmt.Errorf("%w: got magic=%q version=%d", ErrInvalidWALHeader, string(header[:7]), header[7])
	}

	// Sequentially scan frames starting immediately after the header.
	offset := int64(walHeaderSize)
	lenBuf := make([]byte, 4)

	for offset < fileSize {
		rem := fileSize - offset

		// Case 1: Fewer than 4 bytes remain -> process died while writing FrameLen.
		if rem < 4 {
			if err := truncateTail(f, offset, &report, rem); err != nil {
				_ = f.Close()
				return nil, RecoveryReport{}, err
			}
			break
		}

		if _, err := io.ReadFull(f, lenBuf); err != nil {
			_ = f.Close()
			return nil, RecoveryReport{}, fmt.Errorf("read frame length at offset %d: %w", offset, err)
		}
		frameLen := binary.BigEndian.Uint32(lenBuf)

		// Case 2: Declared frame length is out of sane bounds or runs past EOF.
		if frameLen > walMaxFrame {
			_ = f.Close()
			return nil, RecoveryReport{}, fmt.Errorf("%w: frame length %d exceeds max %d at offset %d", ErrCorruptWAL, frameLen, walMaxFrame, offset)
		}
		if int64(4)+int64(frameLen) > rem {
			if err := truncateTail(f, offset, &report, rem); err != nil {
				_ = f.Close()
				return nil, RecoveryReport{}, err
			}
			break
		}

		if frameLen < walMinFrame {
			nextOffset := offset + 4 + int64(frameLen)
			if nextOffset == fileSize {
				if err := truncateTail(f, offset, &report, rem); err != nil {
					_ = f.Close()
					return nil, RecoveryReport{}, err
				}
				break
			}
			_ = f.Close()
			return nil, RecoveryReport{}, fmt.Errorf("%w: undersized frame (%d bytes) at offset %d", ErrCorruptWAL, frameLen, offset)
		}

		frame := make([]byte, frameLen)
		if _, err := io.ReadFull(f, frame); err != nil {
			_ = f.Close()
			return nil, RecoveryReport{}, fmt.Errorf("read frame body at offset %d: %w", offset, err)
		}

		nextOffset := offset + 4 + int64(frameLen)
		storedCRC := binary.BigEndian.Uint32(frame[0:4])
		body := frame[4:]
		actualCRC := crc32.ChecksumIEEE(body)

		// Case 3: Checksum mismatch.
		// If this is the trailing frame, a crash or unsynced flash page write explains it;
		// truncate cleanly to the last known-good offset.
		// If bytes follow this frame, corruption occurred mid-log: fail fast!
		if actualCRC != storedCRC {
			if nextOffset == fileSize {
				if err := truncateTail(f, offset, &report, rem); err != nil {
					_ = f.Close()
					return nil, RecoveryReport{}, err
				}
				break
			}
			_ = f.Close()
			return nil, RecoveryReport{}, fmt.Errorf(
				"%w: CRC32 mismatch at offset %d (stored=0x%08x computed=0x%08x)",
				ErrCorruptWAL, offset, storedCRC, actualCRC,
			)
		}

		rec, err := decodeRecordBody(body)
		if err != nil {
			if nextOffset == fileSize {
				if err := truncateTail(f, offset, &report, rem); err != nil {
					_ = f.Close()
					return nil, RecoveryReport{}, err
				}
				break
			}
			_ = f.Close()
			return nil, RecoveryReport{}, fmt.Errorf("%w: %v at offset %d", ErrCorruptWAL, err, offset)
		}

		if replayFn != nil {
			replayFn(rec)
		}
		report.RecordsReplayed++
		offset = nextOffset
	}

	// Position the file cursor at the exact end of valid data for future appends.
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, RecoveryReport{}, fmt.Errorf("seek WAL end: %w", err)
	}
	report.ValidBytes = offset

	return &WAL{
		dir:    dir,
		path:   walPath,
		policy: policy,
		file:   f,
		size:   offset,
	}, report, nil
}

// Append encodes rec into a single contiguous byte buffer, writes it to wal.log,
// and fsyncs immediately if FsyncAlways is enabled.
func (w *WAL) Append(rec Record) error {
	buf := encodeFrame(rec)
	n, err := w.file.Write(buf)
	if err != nil {
		return fmt.Errorf("append WAL: %w", err)
	}
	w.size += int64(n)
	w.dirty = true

	if w.policy == FsyncAlways {
		return w.Sync()
	}
	return nil
}

// Sync flushes OS page-cache buffers for wal.log to durable storage if dirty.
func (w *WAL) Sync() error {
	if !w.dirty || w.file == nil {
		return nil
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("fsync WAL: %w", err)
	}
	w.dirty = false
	return nil
}

// Size returns the current WAL byte size on disk.
func (w *WAL) Size() int64 {
	return w.size
}

// Path returns the filesystem path of wal.log.
func (w *WAL) Path() string {
	return w.path
}

// Close flushes pending dirty buffers (unless FsyncNo) and closes the file handle.
func (w *WAL) Close() error {
	if w.file == nil {
		return nil
	}
	var syncErr error
	if w.policy != FsyncNo {
		syncErr = w.Sync()
	}
	closeErr := w.file.Close()
	w.file = nil
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// BeginCompactTemp creates a fresh temporary WAL file for online compaction and
// writes the 8-byte header. Safe to run in a background goroutine while the
// actor keeps serving reads and writes.
func BeginCompactTemp(dir string) (*os.File, string, error) {
	tmpPath := filepath.Join(dir, walCompactTempName)
	f, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, "", fmt.Errorf("create compaction temp WAL: %w", err)
	}
	if err := writeWALHeader(f); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return nil, "", err
	}
	return f, tmpPath, nil
}

// WriteRecordTo writes a single encoded CRC32 frame to w (used during compaction).
func WriteRecordTo(w io.Writer, rec Record) (int, error) {
	buf := encodeFrame(rec)
	return w.Write(buf)
}

// FinishAtomicSwap appends any final delta records written during compaction,
// fsyncs the temp file, atomically replaces wal.log via POSIX rename, fsyncs
// the parent directory so the rename survives power loss, and reopens wal.log.
func (w *WAL) FinishAtomicSwap(tmpFile *os.File, tmpPath string, delta []Record) error {
	for _, rec := range delta {
		if _, err := WriteRecordTo(tmpFile, rec); err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return fmt.Errorf("write compaction delta: %w", err)
		}
	}

	// Step 1: Ensure every byte of the compacted WAL is durable on disk BEFORE rename.
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("fsync compacted WAL: %w", err)
	}
	info, err := tmpFile.Stat()
	if err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("stat compacted WAL: %w", err)
	}
	newSize := info.Size()

	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close compacted WAL: %w", err)
	}

	// Step 2: Close the old WAL file handle before swapping inodes.
	if w.file != nil {
		if err := w.file.Close(); err != nil {
			return fmt.Errorf("close old WAL before swap: %w", err)
		}
		w.file = nil
	}

	// Step 3: Atomic POSIX rename replaces the directory entry in one operation.
	if err := os.Rename(tmpPath, w.path); err != nil {
		return fmt.Errorf("atomic rename compacted WAL: %w", err)
	}

	// Step 4: fsync the parent directory so the new inode mapping survives power loss.
	if err := syncDir(w.dir); err != nil {
		return err
	}

	// Step 5: Reopen wal.log positioned at EOF for future appends.
	f, err := os.OpenFile(w.path, os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("reopen compacted WAL: %w", err)
	}
	if _, err := f.Seek(newSize, io.SeekStart); err != nil {
		_ = f.Close()
		return fmt.Errorf("seek compacted WAL end: %w", err)
	}
	w.file = f
	w.size = newSize
	w.dirty = false
	return nil
}

// InspectWAL reads wal.log non-destructively and returns decoded frame metadata
// plus hex previews so tools and the HTML lab can visualize raw on-disk state.
func InspectWAL(dir string) ([]WALFrameInfo, int64, error) {
	walPath := filepath.Join(dir, walFileName)
	data, err := os.ReadFile(walPath)
	if err != nil {
		return nil, 0, err
	}
	total := int64(len(data))
	if total < walHeaderSize {
		return nil, total, ErrInvalidWALHeader
	}
	if string(data[:7]) != walMagic || data[7] != walVersion {
		return nil, total, ErrInvalidWALHeader
	}

	var frames []WALFrameInfo
	offset := int64(walHeaderSize)
	for offset < total {
		rem := total - offset
		if rem < 4 {
			frames = append(frames, WALFrameInfo{
				Offset:     offset,
				Length:     uint32(rem),
				HexPreview: hexPreview(data[offset:]),
				Valid:      false,
				Error:      fmt.Sprintf("truncated frame length (%d bytes at tail)", rem),
			})
			break
		}
		frameLen := binary.BigEndian.Uint32(data[offset : offset+4])
		if frameLen < walMinFrame || frameLen > walMaxFrame || int64(4)+int64(frameLen) > rem {
			frames = append(frames, WALFrameInfo{
				Offset:     offset,
				Length:     frameLen,
				HexPreview: hexPreview(data[offset:]),
				Valid:      false,
				Error:      fmt.Sprintf("torn frame: header declares %d bytes, only %d remain", frameLen, rem-4),
			})
			break
		}

		rawFrame := data[offset : offset+4+int64(frameLen)]
		storedCRC := binary.BigEndian.Uint32(rawFrame[4:8])
		body := rawFrame[8:]
		actualCRC := crc32.ChecksumIEEE(body)

		fi := WALFrameInfo{
			Offset:     offset,
			Length:     frameLen,
			CRC32Hex:   fmt.Sprintf("0x%08x", storedCRC),
			HexPreview: hexPreview(rawFrame),
			Valid:      actualCRC == storedCRC,
		}
		if actualCRC != storedCRC {
			fi.Error = fmt.Sprintf("CRC32 mismatch (stored=0x%08x computed=0x%08x)", storedCRC, actualCRC)
		} else if rec, decErr := decodeRecordBody(body); decErr != nil {
			fi.Valid = false
			fi.Error = decErr.Error()
		} else {
			fi.Op = rec.Op.String()
			fi.Key = rec.Key
			fi.Value = string(rec.Value)
			fi.ExpireAtMs = rec.ExpireAtMs
		}

		frames = append(frames, fi)
		offset += 4 + int64(frameLen)
	}
	return frames, total, nil
}

// encodeFrame builds a complete [FrameLen | CRC32 | Body] wire frame in one allocation.
func encodeFrame(rec Record) []byte {
	keyLen := len(rec.Key)
	valLen := len(rec.Value)
	bodyLen := walBodyFixed + keyLen + valLen
	frameLen := 4 + bodyLen

	buf := make([]byte, 4+frameLen)
	binary.BigEndian.PutUint32(buf[0:4], uint32(frameLen))

	body := buf[8:]
	body[0] = byte(rec.Op)
	binary.BigEndian.PutUint64(body[1:9], uint64(rec.ExpireAtMs))
	binary.BigEndian.PutUint32(body[9:13], uint32(keyLen))
	binary.BigEndian.PutUint32(body[13:17], uint32(valLen))
	copy(body[17:17+keyLen], rec.Key)
	copy(body[17+keyLen:], rec.Value)

	crc := crc32.ChecksumIEEE(body)
	binary.BigEndian.PutUint32(buf[4:8], crc)
	return buf
}

// decodeRecordBody parses the checksum-verified payload bytes into a Record.
func decodeRecordBody(body []byte) (Record, error) {
	if len(body) < walBodyFixed {
		return Record{}, fmt.Errorf("body shorter than %d bytes", walBodyFixed)
	}
	op := OpCode(body[0])
	if op < OpSet || op > OpFlush {
		return Record{}, fmt.Errorf("unknown opcode %d", byte(op))
	}
	expireAtMs := int64(binary.BigEndian.Uint64(body[1:9]))
	keyLen := binary.BigEndian.Uint32(body[9:13])
	valLen := binary.BigEndian.Uint32(body[13:17])

	expected := uint64(walBodyFixed) + uint64(keyLen) + uint64(valLen)
	if expected != uint64(len(body)) {
		return Record{}, fmt.Errorf("length mismatch: header expects %d bytes, frame has %d", expected, len(body))
	}

	keyStart := walBodyFixed
	keyEnd := keyStart + int(keyLen)
	valEnd := keyEnd + int(valLen)

	var val []byte
	if valLen > 0 {
		val = make([]byte, valLen)
		copy(val, body[keyEnd:valEnd])
	}

	return Record{
		Op:         op,
		ExpireAtMs: expireAtMs,
		Key:        string(body[keyStart:keyEnd]),
		Value:      val,
	}, nil
}

func writeWALHeader(w io.Writer) error {
	header := make([]byte, walHeaderSize)
	copy(header[:7], walMagic)
	header[7] = walVersion
	if _, err := w.Write(header); err != nil {
		return fmt.Errorf("write WAL header: %w", err)
	}
	return nil
}

func truncateTail(f *os.File, validOffset int64, report *RecoveryReport, dropped int64) error {
	if err := f.Truncate(validOffset); err != nil {
		return fmt.Errorf("truncate torn WAL tail to %d: %w", validOffset, err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync truncated WAL: %w", err)
	}
	report.TornTailRepaired = true
	report.TruncatedBytes = dropped
	return nil
}

// syncDir fsyncs a directory file descriptor so file creations and atomic
// renames are persisted across power loss on POSIX filesystems (ext4/XFS/APFS).
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open dir for sync: %w", err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return fmt.Errorf("sync dir %s: %w", dir, syncErr)
	}
	return closeErr
}

func hexPreview(b []byte) string {
	const maxBytes = 28
	if len(b) <= maxBytes {
		return hex.EncodeToString(b)
	}
	return hex.EncodeToString(b[:maxBytes]) + "..."
}
