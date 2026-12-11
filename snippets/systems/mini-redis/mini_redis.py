"""Mini-Redis KV Store (TTL + WAL Crash Recovery) — Python 3.12 parity engine.

Shares the exact byte-for-byte binary WAL wire format with the Go engine in go/wal.go:
  - 8-byte header: b"MREDWAL\\x01"
  - Big-endian frames: [FrameLen:u32 | CRC32:u32 | Op:u8 | ExpireAtMs:i64 | KeyLen:u32 | ValLen:u32 | Key | Val]

A WAL file written in Go can be replayed by Python (and vice versa).
"""

from __future__ import annotations

import os
import queue
import random
import struct
import threading
import time
import zlib
from dataclasses import dataclass
from enum import IntEnum
from pathlib import Path
from typing import Callable, Optional

WAL_MAGIC = b"MREDWAL"
WAL_VERSION = 1
WAL_HEADER = WAL_MAGIC + bytes([WAL_VERSION])
WAL_HEADER_SIZE = 8
WAL_BODY_FIXED = 17  # 1 (op) + 8 (expire_at_ms) + 4 (key_len) + 4 (val_len)
WAL_MIN_FRAME = 4 + WAL_BODY_FIXED
WAL_MAX_FRAME = 64 * 1024 * 1024  # 64 MiB defensive limit
WAL_FILENAME = "wal.log"
WAL_COMPACT_TMP = "wal.log.compact.tmp"

_BODY_HEADER_STRUCT = struct.Struct("!BqII")  # op:u8, expire_at_ms:i64, key_len:u32, val_len:u32
_PREFIX_STRUCT = struct.Struct("!II")  # frame_len:u32, crc32:u32


class OpCode(IntEnum):
    SET = 1
    DEL = 2
    EXPIRE = 3
    FLUSH = 4


class InvalidWALHeaderError(ValueError):
    """Raised when wal.log does not begin with the MREDWAL\\x01 header."""


class CorruptWALError(ValueError):
    """Raised on mid-log checksum or framing corruption (never silently skipped)."""


class EngineClosedError(RuntimeError):
    """Raised when a command is submitted to a closed MiniRedis instance."""


class Clock:
    """Abstract wall-clock source for deterministic TTL and downtime tests."""

    def now_ms(self) -> int:
        return int(time.time() * 1000)


class FakeClock(Clock):
    """Thread-safe controllable clock eliminating time.sleep in tests."""

    def __init__(self, start_ms: int = 1_765_454_400_000) -> None:
        self._lock = threading.Lock()
        self._now_ms = start_ms

    def now_ms(self) -> int:
        with self._lock:
            return self._now_ms

    def advance_ms(self, delta_ms: int) -> None:
        with self._lock:
            self._now_ms += delta_ms


@dataclass(slots=True)
class WALRecord:
    op: OpCode
    expire_at_ms: int
    key: str
    value: bytes = b""


@dataclass(slots=True)
class RecoveryReport:
    records_replayed: int = 0
    expired_skipped: int = 0
    torn_tail_repaired: bool = False
    truncated_bytes: int = 0
    valid_bytes: int = 0


@dataclass(slots=True)
class CompactResult:
    keys_written: int
    delta_records: int
    old_bytes: int
    new_bytes: int


def encode_frame(rec: WALRecord) -> bytes:
    """Encode a WALRecord into [FrameLen | CRC32 | Body] matching go/wal.go."""
    key_b = rec.key.encode("utf-8")
    val_b = rec.value
    body = _BODY_HEADER_STRUCT.pack(int(rec.op), rec.expire_at_ms, len(key_b), len(val_b)) + key_b + val_b
    crc = zlib.crc32(body) & 0xFFFFFFFF
    frame_len = 4 + len(body)
    return _PREFIX_STRUCT.pack(frame_len, crc) + body


def decode_body(body: bytes) -> WALRecord:
    """Decode a CRC-verified frame body into a WALRecord."""
    if len(body) < WAL_BODY_FIXED:
        raise ValueError(f"body shorter than {WAL_BODY_FIXED} bytes")
    op_raw, expire_at_ms, key_len, val_len = _BODY_HEADER_STRUCT.unpack_from(body, 0)
    try:
        op = OpCode(op_raw)
    except ValueError as exc:
        raise ValueError(f"unknown opcode {op_raw}") from exc

    expected = WAL_BODY_FIXED + key_len + val_len
    if expected != len(body):
        raise ValueError(f"length mismatch: expected {expected}, got {len(body)}")

    key_end = WAL_BODY_FIXED + key_len
    key = body[WAL_BODY_FIXED:key_end].decode("utf-8")
    value = body[key_end : key_end + val_len]
    return WALRecord(op=op, expire_at_ms=expire_at_ms, key=key, value=value)


def _sync_dir(dir_path: Path) -> None:
    """fsync the parent directory so POSIX renames and file creations survive power loss."""
    if not hasattr(os, "O_DIRECTORY"):
        return
    fd = os.open(str(dir_path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class BinaryWAL:
    """Append-only binary WAL with CRC32 framing, torn-tail repair, and atomic swap."""

    def __init__(self, dir_path: Path, fsync_policy: str = "everysec") -> None:
        if fsync_policy not in ("always", "everysec", "no"):
            raise ValueError(f"invalid fsync_policy: {fsync_policy!r}")
        self.dir = dir_path
        self.path = dir_path / WAL_FILENAME
        self.policy = fsync_policy
        self._file: Optional[object] = None
        self.size = 0
        self._dirty = False

    def open_and_recover(self, replay_fn: Callable[[WALRecord], None]) -> RecoveryReport:
        self.dir.mkdir(parents=True, exist_ok=True)
        # Clean up any leftover temp file from a crash mid-compaction.
        tmp_leftover = self.dir / WAL_COMPACT_TMP
        if tmp_leftover.exists():
            tmp_leftover.unlink()

        if not self.path.exists():
            self.path.touch()

        fh = open(self.path, "r+b")
        self._file = fh
        file_size = os.fstat(fh.fileno()).st_size
        report = RecoveryReport()

        if file_size == 0:
            fh.write(WAL_HEADER)
            fh.flush()
            os.fsync(fh.fileno())
            _sync_dir(self.dir)
            self.size = WAL_HEADER_SIZE
            report.valid_bytes = WAL_HEADER_SIZE
            return report

        if file_size < WAL_HEADER_SIZE:
            fh.close()
            self._file = None
            raise InvalidWALHeaderError(f"WAL shorter than {WAL_HEADER_SIZE}-byte header")

        header = fh.read(WAL_HEADER_SIZE)
        if header != WAL_HEADER:
            fh.close()
            self._file = None
            raise InvalidWALHeaderError(f"invalid WAL header: {header!r}")

        offset = WAL_HEADER_SIZE
        while offset < file_size:
            rem = file_size - offset
            if rem < 4:
                self._truncate_tail(fh, offset, report, rem)
                break

            (frame_len,) = struct.unpack("!I", fh.read(4))
            if frame_len > WAL_MAX_FRAME:
                fh.close()
                self._file = None
                raise CorruptWALError(f"frame length {frame_len} exceeds max {WAL_MAX_FRAME} at offset {offset}")

            if 4 + frame_len > rem:
                self._truncate_tail(fh, offset, report, rem)
                break

            next_offset = offset + 4 + frame_len
            if frame_len < WAL_MIN_FRAME:
                if next_offset == file_size:
                    self._truncate_tail(fh, offset, report, rem)
                    break
                fh.close()
                self._file = None
                raise CorruptWALError(f"undersized frame ({frame_len}B) at offset {offset}")

            frame = fh.read(frame_len)
            (stored_crc,) = struct.unpack_from("!I", frame, 0)
            body = frame[4:]
            actual_crc = zlib.crc32(body) & 0xFFFFFFFF

            if actual_crc != stored_crc:
                if next_offset == file_size:
                    self._truncate_tail(fh, offset, report, rem)
                    break
                fh.close()
                self._file = None
                raise CorruptWALError(
                    f"CRC32 mismatch at offset {offset} (stored=0x{stored_crc:08x} computed=0x{actual_crc:08x})"
                )

            try:
                rec = decode_body(body)
            except ValueError as exc:
                if next_offset == file_size:
                    self._truncate_tail(fh, offset, report, rem)
                    break
                fh.close()
                self._file = None
                raise CorruptWALError(f"{exc} at offset {offset}") from exc

            replay_fn(rec)
            report.records_replayed += 1
            offset = next_offset

        fh.seek(offset)
        self.size = offset
        report.valid_bytes = offset
        return report

    def _truncate_tail(self, fh, valid_offset: int, report: RecoveryReport, dropped: int) -> None:
        fh.truncate(valid_offset)
        fh.flush()
        os.fsync(fh.fileno())
        report.torn_tail_repaired = True
        report.truncated_bytes = dropped

    def append(self, rec: WALRecord) -> None:
        frame = encode_frame(rec)
        assert self._file is not None
        self._file.write(frame)
        self._file.flush()
        self.size += len(frame)
        self._dirty = True
        if self.policy == "always":
            self.sync()

    def sync(self) -> None:
        if not self._dirty or self._file is None:
            return
        self._file.flush()
        os.fsync(self._file.fileno())
        self._dirty = False

    def finish_atomic_swap(self, tmp_path: Path, delta: list[WALRecord]) -> None:
        """Append compaction delta, fsync, atomically replace wal.log, and fsync dir."""
        with open(tmp_path, "ab") as tmp_fh:
            for rec in delta:
                tmp_fh.write(encode_frame(rec))
            tmp_fh.flush()
            os.fsync(tmp_fh.fileno())
            new_size = os.fstat(tmp_fh.fileno()).st_size

        if self._file is not None:
            self._file.close()
            self._file = None

        os.replace(tmp_path, self.path)
        _sync_dir(self.dir)

        fh = open(self.path, "r+b")
        fh.seek(new_size)
        self._file = fh
        self.size = new_size
        self._dirty = False

    def close(self, crash: bool = False) -> None:
        if self._file is None:
            return
        if not crash and self.policy != "no":
            self.sync()
        self._file.close()
        self._file = None


@dataclass(slots=True)
class _Entry:
    value: bytes
    expire_at_ms: int = 0


class MiniRedis:
    """Single-writer actor KV store with hybrid TTL, CRC32 WAL, and atomic compaction."""

    def __init__(
        self,
        data_dir: str | Path,
        *,
        fsync_policy: str = "everysec",
        clock: Optional[Clock] = None,
        active_ttl_interval_s: float = 0.1,
    ) -> None:
        self.dir = Path(data_dir)
        self.clock = clock or Clock()
        self.fsync_policy = fsync_policy
        self._active_ttl_interval_s = active_ttl_interval_s

        # Actor-owned state (never mutated outside _actor_loop after __init__):
        self._data: dict[str, _Entry] = {}
        self._expiring: set[str] = set()
        self._compacting = False
        self._compact_delta: list[WALRecord] = []
        self._wal = BinaryWAL(self.dir, fsync_policy=fsync_policy)

        self.expired_passive = 0
        self.expired_active = 0
        self.compactions = 0

        now_ms = self.clock.now_ms()
        expired_skipped = 0

        def _replay(rec: WALRecord) -> None:
            nonlocal expired_skipped
            if rec.op == OpCode.SET:
                if rec.expire_at_ms > 0 and now_ms >= rec.expire_at_ms:
                    self._data.pop(rec.key, None)
                    self._expiring.discard(rec.key)
                    expired_skipped += 1
                    return
                self._data[rec.key] = _Entry(value=rec.value, expire_at_ms=rec.expire_at_ms)
                if rec.expire_at_ms > 0:
                    self._expiring.add(rec.key)
                else:
                    self._expiring.discard(rec.key)
            elif rec.op == OpCode.DEL:
                self._data.pop(rec.key, None)
                self._expiring.discard(rec.key)
            elif rec.op == OpCode.EXPIRE:
                ent = self._data.get(rec.key)
                if ent is None:
                    return
                if rec.expire_at_ms > 0 and now_ms >= rec.expire_at_ms:
                    self._data.pop(rec.key, None)
                    self._expiring.discard(rec.key)
                    expired_skipped += 1
                    return
                ent.expire_at_ms = rec.expire_at_ms
                if rec.expire_at_ms > 0:
                    self._expiring.add(rec.key)
                else:
                    self._expiring.discard(rec.key)
            elif rec.op == OpCode.FLUSH:
                self._data.clear()
                self._expiring.clear()

        self.recovery = self._wal.open_and_recover(_replay)
        self.recovery.expired_skipped = expired_skipped

        self._cmd_q: queue.Queue = queue.Queue(maxsize=256)
        self._closed = False
        self._crash_mode = False
        self._stop_event = threading.Event()
        self._actor_thread = threading.Thread(target=self._actor_loop, name="miniredis-actor", daemon=True)
        self._actor_thread.start()

    # --- Public client API ---

    def set(self, key: str, value: bytes | str, *, ttl_ms: int = 0) -> None:
        if ttl_ms < 0:
            raise ValueError("ttl_ms must be >= 0")
        raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        self._submit(("SET", key, raw, ttl_ms))

    def get(self, key: str) -> Optional[bytes]:
        return self._submit(("GET", key))

    def delete(self, *keys: str) -> int:
        return self._submit(("DEL", keys))

    def exists(self, key: str) -> bool:
        return self._submit(("EXISTS", key))

    def expire(self, key: str, ttl_ms: int) -> bool:
        return self._submit(("EXPIRE", key, ttl_ms))

    def pttl(self, key: str) -> int:
        return self._submit(("PTTL", key))

    def keys(self) -> list[str]:
        return self._submit(("KEYS",))

    def dbsize(self) -> int:
        return self._submit(("DBSIZE",))

    def flushdb(self) -> None:
        self._submit(("FLUSHDB",))

    def active_expire_now(self) -> int:
        return self._submit(("ACTIVE_EXPIRE",))

    def wal_size_bytes(self) -> int:
        return self._submit(("WAL_SIZE",))

    def compact(self) -> CompactResult:
        """Online two-phase atomic WAL rewrite mirroring go/engine.go."""
        snapshot: list[WALRecord] = self._submit(("COMPACT_START",))
        tmp_path = self.dir / WAL_COMPACT_TMP
        try:
            with open(tmp_path, "wb") as fh:
                fh.write(WAL_HEADER)
                for rec in snapshot:
                    fh.write(encode_frame(rec))
                fh.flush()
                os.fsync(fh.fileno())
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink()
            self._submit(("COMPACT_ABORT",))
            raise

        delta_count, old_bytes, new_bytes = self._submit(("COMPACT_FINISH", tmp_path))
        return CompactResult(
            keys_written=len(snapshot),
            delta_records=delta_count,
            old_bytes=old_bytes,
            new_bytes=new_bytes,
        )

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._stop_event.set()
        self._cmd_q.put(None)
        self._actor_thread.join(timeout=5.0)

    def simulate_crash(self, torn_tail: bytes = b"") -> None:
        """Abort actor without fsyncing and optionally append torn bytes to wal.log."""
        if not self._closed:
            self._crash_mode = True
            self._closed = True
            self._stop_event.set()
            self._cmd_q.put(None)
            self._actor_thread.join(timeout=5.0)
        if torn_tail:
            with open(self.dir / WAL_FILENAME, "ab") as fh:
                fh.write(torn_tail)

    # --- Single-writer actor internals ---

    def _submit(self, payload: tuple):
        if self._closed:
            raise EngineClosedError("MiniRedis engine is closed")
        reply_q: queue.Queue = queue.Queue(maxsize=1)
        self._cmd_q.put((payload, reply_q))
        ok, result = reply_q.get()
        if not ok:
            raise result
        return result

    def _actor_loop(self) -> None:
        last_ttl = time.monotonic()
        last_fsync = time.monotonic()
        poll_timeout = 0.05

        try:
            while not self._stop_event.is_set():
                try:
                    item = self._cmd_q.get(timeout=poll_timeout)
                except queue.Empty:
                    item = None

                if item is None:
                    if self._stop_event.is_set():
                        break
                else:
                    payload, reply_q = item
                    try:
                        res = self._handle(payload)
                        reply_q.put((True, res))
                    except Exception as exc:
                        reply_q.put((False, exc))

                now_mono = time.monotonic()
                if self._active_ttl_interval_s > 0 and (now_mono - last_ttl) >= self._active_ttl_interval_s:
                    self._active_expire_cycle()
                    last_ttl = now_mono
                if self.fsync_policy == "everysec" and (now_mono - last_fsync) >= 1.0:
                    self._wal.sync()
                    last_fsync = now_mono
        finally:
            self._wal.close(crash=self._crash_mode)

    def _append_wal(self, rec: WALRecord) -> None:
        self._wal.append(rec)
        if self._compacting:
            self._compact_delta.append(rec)

    def _get_live(self, key: str, now_ms: int) -> Optional[_Entry]:
        ent = self._data.get(key)
        if ent is None:
            return None
        if ent.expire_at_ms > 0 and now_ms >= ent.expire_at_ms:
            del self._data[key]
            self._expiring.discard(key)
            self.expired_passive += 1
            self._append_wal(WALRecord(op=OpCode.DEL, expire_at_ms=0, key=key))
            return None
        return ent

    def _active_expire_cycle(self) -> int:
        if not self._expiring:
            return 0
        now_ms = self.clock.now_ms()
        total = 0
        for _ in range(4):
            if not self._expiring:
                break
            sample = random.sample(list(self._expiring), min(20, len(self._expiring)))
            expired = 0
            for k in sample:
                ent = self._data.get(k)
                if ent is None:
                    self._expiring.discard(k)
                elif ent.expire_at_ms > 0 and now_ms >= ent.expire_at_ms:
                    del self._data[k]
                    self._expiring.discard(k)
                    self._append_wal(WALRecord(op=OpCode.DEL, expire_at_ms=0, key=k))
                    expired += 1
                    total += 1
                    self.expired_active += 1
            if expired * 4 <= len(sample):
                break
        return total

    def _handle(self, payload: tuple):
        cmd = payload[0]
        now_ms = self.clock.now_ms()

        if cmd == "SET":
            _, key, raw, ttl_ms = payload
            exp = (now_ms + ttl_ms) if ttl_ms > 0 else 0
            # Write-Ahead Invariant: persist before mutating memory.
            self._append_wal(WALRecord(op=OpCode.SET, expire_at_ms=exp, key=key, value=raw))
            self._data[key] = _Entry(value=raw, expire_at_ms=exp)
            if exp > 0:
                self._expiring.add(key)
            else:
                self._expiring.discard(key)
            return None

        if cmd == "GET":
            ent = self._get_live(payload[1], now_ms)
            return None if ent is None else ent.value

        if cmd == "DEL":
            deleted = 0
            for k in payload[1]:
                ent = self._data.get(k)
                if ent is None:
                    continue
                was_expired = ent.expire_at_ms > 0 and now_ms >= ent.expire_at_ms
                self._append_wal(WALRecord(op=OpCode.DEL, expire_at_ms=0, key=k))
                del self._data[k]
                self._expiring.discard(k)
                if was_expired:
                    self.expired_passive += 1
                else:
                    deleted += 1
            return deleted

        if cmd == "EXISTS":
            return self._get_live(payload[1], now_ms) is not None

        if cmd == "EXPIRE":
            _, key, ttl_ms = payload
            ent = self._get_live(key, now_ms)
            if ent is None:
                return False
            if ttl_ms <= 0:
                self._append_wal(WALRecord(op=OpCode.DEL, expire_at_ms=0, key=key))
                del self._data[key]
                self._expiring.discard(key)
                return True
            exp = now_ms + ttl_ms
            self._append_wal(WALRecord(op=OpCode.EXPIRE, expire_at_ms=exp, key=key))
            ent.expire_at_ms = exp
            self._expiring.add(key)
            return True

        if cmd == "PTTL":
            ent = self._get_live(payload[1], now_ms)
            if ent is None:
                return -2
            if ent.expire_at_ms == 0:
                return -1
            return max(0, ent.expire_at_ms - now_ms)

        if cmd == "KEYS":
            return sorted(k for k in list(self._data.keys()) if self._get_live(k, now_ms) is not None)

        if cmd == "DBSIZE":
            return sum(1 for k in list(self._data.keys()) if self._get_live(k, now_ms) is not None)

        if cmd == "FLUSHDB":
            self._append_wal(WALRecord(op=OpCode.FLUSH, expire_at_ms=0, key=""))
            self._data.clear()
            self._expiring.clear()
            return None

        if cmd == "ACTIVE_EXPIRE":
            return self._active_expire_cycle()

        if cmd == "WAL_SIZE":
            return self._wal.size

        if cmd == "COMPACT_START":
            if self._compacting:
                raise RuntimeError("WAL compaction already in progress")
            snap: list[WALRecord] = []
            for k in sorted(list(self._data.keys())):
                ent = self._get_live(k, now_ms)
                if ent is not None:
                    snap.append(WALRecord(op=OpCode.SET, expire_at_ms=ent.expire_at_ms, key=k, value=ent.value))
            self._compacting = True
            self._compact_delta = []
            return snap

        if cmd == "COMPACT_FINISH":
            tmp_path: Path = payload[1]
            old_bytes = self._wal.size
            delta_count = len(self._compact_delta)
            try:
                self._wal.finish_atomic_swap(tmp_path, self._compact_delta)
                self.compactions += 1
            finally:
                self._compacting = False
                self._compact_delta = []
            return delta_count, old_bytes, self._wal.size

        if cmd == "COMPACT_ABORT":
            self._compacting = False
            self._compact_delta = []
            return None

        raise ValueError(f"unknown actor command {cmd!r}")
