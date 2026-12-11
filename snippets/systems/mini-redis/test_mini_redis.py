"""Unit, crash-recovery, TTL, and atomic compaction tests for mini_redis.py."""

from __future__ import annotations

import tempfile
import threading
import unittest
from pathlib import Path

from mini_redis import (
    CorruptWALError,
    FakeClock,
    MiniRedis,
    OpCode,
    WAL_FILENAME,
    WAL_HEADER_SIZE,
    WALRecord,
    encode_frame,
)


class TestMiniRedisPython(unittest.TestCase):
    def test_basic_kv_and_binary_payloads(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = MiniRedis(tmp, fsync_policy="always", active_ttl_interval_s=0)
            try:
                raw = b"hello\r\nworld\x00!"
                db.set("bin", raw)
                db.set("name", "alice")
                self.assertEqual(db.get("bin"), raw)
                self.assertEqual(db.get("name"), b"alice")
                self.assertEqual(db.dbsize(), 2)
                self.assertEqual(db.delete("name", "missing"), 1)
                self.assertFalse(db.exists("name"))
                db.flushdb()
                self.assertEqual(db.dbsize(), 0)
            finally:
                db.close()

    def test_passive_and_active_ttl_with_fake_clock(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            clk = FakeClock(start_ms=1_700_000_000_000)
            db = MiniRedis(tmp, fsync_policy="no", clock=clk, active_ttl_interval_s=0)
            try:
                db.set("persist", "ok")
                db.set("passive", "soon", ttl_ms=5_000)
                for i in range(25):
                    db.set(f"active:{i}", "temp", ttl_ms=10_000)

                self.assertEqual(db.pttl("missing"), -2)
                self.assertEqual(db.pttl("persist"), -1)
                self.assertEqual(db.pttl("passive"), 5_000)

                clk.advance_ms(6_000)
                self.assertIsNone(db.get("passive"))
                self.assertEqual(db.expired_passive, 1)

                clk.advance_ms(5_000)
                self.assertEqual(db.active_expire_now(), 25)
                self.assertEqual(db.dbsize(), 1)
            finally:
                db.close()

    def test_crash_recovery_and_downtime_expiration(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            clk = FakeClock(start_ms=1_700_000_000_000)
            db = MiniRedis(tmp, fsync_policy="always", clock=clk, active_ttl_interval_s=0)
            db.set("keep", "durable")
            db.set("short", "ephemeral", ttl_ms=10_000)
            db.set("long", "survives", ttl_ms=300_000)
            db.simulate_crash()

            clk.advance_ms(60_000)

            db2 = MiniRedis(tmp, fsync_policy="always", clock=clk, active_ttl_interval_s=0)
            try:
                self.assertEqual(db2.recovery.expired_skipped, 1)
                self.assertEqual(db2.get("keep"), b"durable")
                self.assertIsNone(db2.get("short"))
                self.assertEqual(db2.get("long"), b"survives")
                self.assertEqual(db2.pttl("long"), 240_000)
            finally:
                db2.close()

    def test_torn_tail_repair_variants(self) -> None:
        full_frame = encode_frame(WALRecord(op=OpCode.SET, expire_at_ms=0, key="victim", value=b"uncommitted"))
        bad_crc = bytearray(full_frame)
        bad_crc[-1] ^= 0xFF

        for name, tail in [
            ("2-byte-length", full_frame[:2]),
            ("mid-payload", full_frame[:14]),
            ("bad-tail-crc", bytes(bad_crc)),
        ]:
            with self.subTest(case=name), tempfile.TemporaryDirectory() as tmp:
                db = MiniRedis(tmp, fsync_policy="always", active_ttl_interval_s=0)
                db.set("k1", "v1")
                db.set("k2", "v2")
                db.simulate_crash(torn_tail=tail)

                db2 = MiniRedis(tmp, fsync_policy="always", active_ttl_interval_s=0)
                try:
                    self.assertTrue(db2.recovery.torn_tail_repaired)
                    self.assertEqual(db2.recovery.truncated_bytes, len(tail))
                    self.assertEqual(db2.get("k1"), b"v1")
                    self.assertEqual(db2.get("k2"), b"v2")
                    self.assertIsNone(db2.get("victim"))
                finally:
                    db2.close()

    def test_mid_log_corruption_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = MiniRedis(tmp, fsync_policy="always", active_ttl_interval_s=0)
            db.set("first", "alpha")
            db.set("second", "beta")
            db.close()

            wal_path = Path(tmp) / WAL_FILENAME
            raw = bytearray(wal_path.read_bytes())
            raw[WAL_HEADER_SIZE + 10] ^= 0xFF
            wal_path.write_bytes(bytes(raw))

            with self.assertRaises(CorruptWALError):
                MiniRedis(tmp, fsync_policy="always", active_ttl_interval_s=0)

    def test_online_atomic_compaction_with_concurrent_writes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = MiniRedis(tmp, fsync_policy="no", active_ttl_interval_s=0)
            for i in range(150):
                db.set(f"hot:{i % 4}", f"val-{i}")

            def _writer() -> None:
                for i in range(25):
                    db.set(f"during:{i}", "safe")

            t = threading.Thread(target=_writer)
            t.start()
            res = db.compact()
            t.join()

            self.assertLess(res.new_bytes, res.old_bytes)
            db.close()

            db2 = MiniRedis(tmp, fsync_policy="no", active_ttl_interval_s=0)
            try:
                for i in range(4):
                    self.assertIsNotNone(db2.get(f"hot:{i}"))
                for i in range(25):
                    self.assertEqual(db2.get(f"during:{i}"), b"safe")
            finally:
                db2.close()


if __name__ == "__main__":
    unittest.main()
