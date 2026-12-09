"""只读取证入口的单元测试（仅标准库，可直接 ``python3 tests/test_forensics.py``）。"""

import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from gravelwake.catalog import Catalog  # noqa: E402
from gravelwake.errors import VolumeError  # noqa: E402
from gravelwake.forensics import (  # noqa: E402
    MAX_FORENSIC_KEYS,
    fingerprint_volume,
    query_forensics,
    serve_forensic,
)
from gravelwake.frames import pack  # noqa: E402
from gravelwake.encoding import encode  # noqa: E402
from gravelwake.records import Record  # noqa: E402
from gravelwake.recovery import mount  # noqa: E402
from gravelwake.runfile import write_run  # noqa: E402
from gravelwake import wal  # noqa: E402


class ForensicTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="gw-forensic-test-"))
        self.root = self.tmp / "volume"
        self.root.mkdir()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def fresh_catalog(self, covered=0):
        catalog = Catalog.initial()
        if covered:
            catalog = catalog.next(runs=(), covered=covered)
        wal.create(self.root / catalog.log)
        catalog.store(self.root)
        return Catalog.load(self.root)

    def append_batch(self, catalog, sequence, rows):
        records = tuple(Record(key, sequence, value) for key, value in rows)
        wal.append(self.root / catalog.log, sequence, records)

    def raw_append(self, catalog, data):
        with (self.root / catalog.log).open("ab") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())

    def results_by_key(self, report):
        return {row["key"]: row for row in report["results"]}


class AcceptedPrefixTests(ForensicTestBase):
    def test_last_write_or_delete_wins_with_revision(self):
        catalog = self.fresh_catalog(covered=0)
        self.append_batch(catalog, 1, [("k/a", "v1"), ("k/b", "b1")])
        self.append_batch(catalog, 2, [("k/a", None), ("k/c", "c1")])
        self.append_batch(catalog, 3, [("k/a", "resurrected")])

        report = query_forensics(self.root, ["k/a", "k/b", "k/c", "k/runonly"])
        by = self.results_by_key(report)
        self.assertEqual(by["k/a"]["status"], "updated")
        self.assertEqual(by["k/a"]["revision"], 3)
        self.assertEqual(by["k/a"]["value"], "resurrected")
        self.assertEqual(by["k/a"]["evidence"]["sequence"], 3)
        self.assertEqual(by["k/a"]["evidence"]["record_index"], 0)
        self.assertGreater(by["k/a"]["evidence"]["frame_offset"], 0)
        self.assertGreater(by["k/a"]["evidence"]["frame_length"], 16)
        self.assertEqual(by["k/b"]["status"], "updated")
        self.assertEqual(by["k/b"]["revision"], 1)
        self.assertEqual(by["k/b"]["evidence"]["record_index"], 1)
        self.assertEqual(by["k/c"]["status"], "updated")
        self.assertEqual(by["k/c"]["revision"], 2)
        self.assertEqual(by["k/runonly"]["status"], "unknown")
        self.assertIsNone(by["k/runonly"]["revision"])
        self.assertEqual(report["counts"], {"updated": 3, "deleted": 0, "unknown": 1})
        self.assertEqual(report["log"]["start_sequence"], 1)
        self.assertIsNone(report["log"]["breakpoint"])
        self.assertEqual(report["log"]["frames_accepted"], 3)

    def test_delete_is_last_word(self):
        catalog = self.fresh_catalog(covered=2)  # 水位 2：日志从序号 3 起
        self.append_batch(catalog, 3, [("k/d", "before")])
        self.append_batch(catalog, 4, [("k/d", None)])
        report = query_forensics(self.root, ["k/d"])
        row = report["results"][0]
        self.assertEqual(row["status"], "deleted")
        self.assertEqual(row["revision"], 4)
        self.assertIsNone(row["value"])
        self.assertEqual(report["catalog"]["covered"], 2)
        self.assertEqual(report["log"]["start_sequence"], 3)

    def test_torn_tail_is_first_breakpoint_and_keys_there_unknown(self):
        catalog = self.fresh_catalog(covered=0)
        self.append_batch(catalog, 1, [("k/ok", "good")])
        tail = pack(encode([2, [["k/bp", "tail-value"], ["k/bp2", "x"]]]))
        self.raw_append(catalog, tail[:-7])  # 未写完的尾帧
        report = query_forensics(self.root, ["k/ok", "k/bp", "k/bp2"])
        by = self.results_by_key(report)
        self.assertEqual(by["k/ok"]["status"], "updated")
        self.assertEqual(by["k/ok"]["revision"], 1)
        self.assertEqual(by["k/bp"]["status"], "unknown")
        self.assertEqual(by["k/bp"]["unknown_reason"], "first-seen-at-breakpoint")
        self.assertTrue(by["k/bp"]["seen_in_unaccepted_bytes"])
        self.assertEqual(report["log"]["breakpoint"]["kind"], "torn-tail")
        self.assertEqual(report["log"]["breakpoint"]["offset"],
                         report["log"]["accepted_bytes"])
        self.assertEqual(report["log"]["frames_accepted"], 1)

    def test_sequence_gap_stops_before_complete_frame(self):
        catalog = self.fresh_catalog(covered=0)
        self.append_batch(catalog, 1, [("k/ok", "good")])
        # 跳过序号 2，直接放入序号 3 的完整帧。
        gap = pack(encode([3, [["k/gap", "complete-but-skipped"]]]))
        self.raw_append(catalog, gap)
        report = query_forensics(self.root, ["k/ok", "k/gap"])
        by = self.results_by_key(report)
        self.assertEqual(by["k/ok"]["status"], "updated")
        self.assertEqual(by["k/gap"]["status"], "unknown")
        self.assertEqual(by["k/gap"]["unknown_reason"], "first-seen-at-breakpoint")
        bp = report["log"]["breakpoint"]
        self.assertEqual(bp["kind"], "sequence-gap")
        self.assertEqual(bp["expected_sequence"], 2)
        self.assertEqual(bp["actual_sequence"], 3)
        self.assertEqual(report["log"]["frames_accepted"], 1)

    def test_checksum_bad_frame_is_breakpoint(self):
        catalog = self.fresh_catalog(covered=0)
        self.append_batch(catalog, 1, [("k/ok", "good")])
        good = bytearray(pack(encode([2, [["k/bad", "x"]]])))
        good[-1] ^= 0xFF  # 破坏载荷最后一个字节，CRC 必然不符
        self.raw_append(catalog, bytes(good))
        report = query_forensics(self.root, ["k/ok", "k/bad"])
        self.assertEqual(report["log"]["breakpoint"]["kind"], "checksum-mismatch")
        self.assertEqual(self.results_by_key(report)["k/bad"]["status"], "unknown")

    def test_key_appearing_before_and_after_breakpoint_uses_accepted_prefix(self):
        catalog = self.fresh_catalog(covered=0)
        self.append_batch(catalog, 1, [("k/mix", "accepted-final")])
        gap = pack(encode([3, [["k/mix", "rejected-later-write"]]]))
        self.raw_append(catalog, gap)
        report = query_forensics(self.root, ["k/mix"])
        row = report["results"][0]
        self.assertEqual(row["status"], "updated")
        self.assertEqual(row["revision"], 1)
        self.assertEqual(row["value"], "accepted-final")


class RunDamageAndReadOnlyTests(ForensicTestBase):
    def test_shortened_published_run_refuses_mount_but_forensic_answers(self):
        catalog = self.fresh_catalog(covered=0)
        records = [
            Record("k/also-seg", 1, "另一个段内键"),
            Record("k/seg-only", 1, "段内值"),
        ]
        run = write_run(self.root, records)
        catalog = Catalog.load(self.root)
        catalog = catalog.next(runs=(run.ref,), covered=1)
        catalog.store(self.root)

        # 正常启动路径必须拒绝已发布短段。
        run_path = self.root / run.ref.name
        raw = run_path.read_bytes()
        run_path.write_bytes(raw[:-2])
        with self.assertRaises(VolumeError) as caught:
            mount(self.root)
        self.assertEqual(caught.exception.code, "run-invalid")

        # 取证不依赖段内容：段内独有键 unknown，WAL 增量照常结论。
        self.append_batch(Catalog.load(self.root), 2, [("k/wal", "落盘后")])
        before = fingerprint_volume(self.root)
        report = query_forensics(self.root, ["k/seg-only", "k/also-seg", "k/wal"])
        after = fingerprint_volume(self.root)
        self.assertEqual(before, after)  # 只读：内容摘要不变
        by = self.results_by_key(report)
        self.assertEqual(by["k/seg-only"]["status"], "unknown")
        self.assertEqual(by["k/also-seg"]["status"], "unknown")
        self.assertEqual(by["k/wal"]["status"], "updated")
        self.assertEqual(by["k/wal"]["revision"], 2)
        run_evidence = report["published_runs"][0]
        self.assertFalse(run_evidence["digest_ok"])
        self.assertEqual(run_evidence["bytes"], len(raw) - 2)

    def test_query_is_read_only_against_full_fingerprint(self):
        catalog = self.fresh_catalog(covered=0)
        self.append_batch(catalog, 1, [("k/a", "v")])
        before = fingerprint_volume(self.root)
        query_forensics(self.root, ["k/a"])
        query_forensics(self.root, ["k/a"] * 1)  # 重复键不影响
        after = fingerprint_volume(self.root)
        self.assertEqual(before, after)
        self.assertEqual(set(before), set(after))

    def test_key_limit_and_key_validation(self):
        catalog = self.fresh_catalog(covered=0)
        with self.assertRaises(Exception):
            query_forensics(self.root, [])
        with self.assertRaises(Exception):
            query_forensics(self.root, [f"k{i}" for i in range(MAX_FORENSIC_KEYS + 1)])
        with self.assertRaises(Exception):
            query_forensics(self.root, ["bad key!"])

    def test_http_entry_answers(self):
        import threading
        catalog = self.fresh_catalog(covered=0)
        self.append_batch(catalog, 1, [("k/http", "hello")])
        server = serve_forensic(self.root, "127.0.0.1", 0)
        host, port = server.server_address[:2]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            import json as _json
            from urllib.request import Request, urlopen
            request = Request(
                f"http://{host}:{port}/api/forensic",
                _json.dumps({"keys": ["k/http", "k/nope"]}).encode(),
                {"Content-Type": "application/json"}, method="POST")
            with urlopen(request, timeout=5) as response:
                report = _json.loads(response.read())
            self.assertEqual(report["results"][0]["status"], "updated")
            self.assertEqual(report["results"][1]["status"], "unknown")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main(verbosity=2)
