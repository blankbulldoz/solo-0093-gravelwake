"""R007 三路径回执对照恢复演练。

值班场景：中断不再只发生在父进程收到回执之后；更难判断的是“回执没到”的批次——
重开后它可能已经完整生效，也可能完全没有生效。本模块在隔离临时卷上用**相同初始
数据**跑三条对照路径，并在三个确定性的中断点实际 SIGKILL 子进程：

- ``acked``           父进程已经收到目标批回执；
- ``durable-unacked`` 目标批完整 WAL 帧已 fsync 持久，但回执尚未到达父进程；
- ``partial-record``  目标批只留下不完整尾帧，尚未形成完整持久记录。

目标批使用编排器分配的**进程外编号**（``R007-TARGET``），与卷内 WAL 序号严格
分开；目标批同批更新两个键并删除一个键。每条路径第一次重开先记录读到的结果，
再提交覆盖目标批全部三个键的覆盖批；第二次重开核对三路径键值一致。

裁决只引用可复核证据：父进程回执文件、中断坐标事件、杀进程后独立解析的 WAL
帧（偏移/长度/CRC/序号/操作）、两次重开报告和覆盖批回执。另有一个证据抽除
对照：复制一条路径的卷与证据，删掉目标批的关联回执后重新裁决，受影响批次
必须显示 ``insufficient-evidence``。

整组只写 10 个短批（预算 12），演练窗口目标 ≤ 10 秒。
"""
from __future__ import annotations

import json
import os
import queue
import shutil
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic

from .catalog import Catalog
from .encoding import decode
from .frames import HEADER, read_frame

MATRIX_ID = "r007-receipt-matrix"
MATRIX_CASE = "receipt-matrix"
BUDGET_BATCHES = 12
TIME_BUDGET_MS = 10_000

PROJECT_ROOT = Path(__file__).resolve().parent.parent
WORKER_MODULE = "gravelwake.matrix_worker"

KEY_A = "mx/r007/a"
KEY_B = "mx/r007/b"
KEY_C = "mx/r007/c"
SCAN_LOWER = "mx/"
SCAN_UPPER = "my"

SEED_A, SEED_B, SEED_C = "初值A-0", "初值B-0", "初值C-0"
TARGET_A, TARGET_B = "目标更新A", "目标更新B"
COVER_A, COVER_B, COVER_C = "覆盖A-9", "覆盖B-9", "覆盖C-9"
WORK_KEY = "work/r007/ack"
WORK_VALUE = "R007-待中断阶段-工作卷确认写"

PATH_ORDER = ("acked", "durable-unacked", "partial-record")

PLAN = {
    "id": MATRIX_ID,
    "external_numbering": (
        "R007-* 是演练编排器/值班台账分配的进程外批次编号，跨三条对照卷保持不变；"
        "WAL 序号是每个隔离卷独立、连续分配的修订号。任何批次都以“外部编号（卷内序号 N）”"
        "双编号引用，二者不得互换。"
    ),
    "scan": {"lower": SCAN_LOWER, "upper": SCAN_UPPER, "limit": 200},
    "keys": {"update_a": KEY_A, "update_b": KEY_B, "delete_c": KEY_C},
    "batches": [
        {"external_id": "R007-SEED", "role": "seed",
         "title": "相同初始数据：一批写入三个键",
         "changes": [
             {"key": KEY_A, "value": SEED_A},
             {"key": KEY_B, "value": SEED_B},
             {"key": KEY_C, "value": SEED_C},
         ]},
        {"external_id": "R007-TARGET", "role": "target",
         "title": "目标批（进程外编号）：同批更新两键并删除一键",
         "changes": [
             {"key": KEY_A, "value": TARGET_A},
             {"key": KEY_B, "value": TARGET_B},
             {"key": KEY_C, "delete": True},
         ]},
        {"external_id": "R007-COVER", "role": "cover",
         "title": "覆盖批：一批覆盖目标批所涉的三个键",
         "changes": [
             {"key": KEY_A, "value": COVER_A},
             {"key": KEY_B, "value": COVER_B},
             {"key": KEY_C, "value": COVER_C},
         ]},
    ],
    "working_write": {
        "external_id": "R007-WORK",
        "title": "隔离演练抵达待中断阶段时，正常工作卷的一笔确认写",
        "changes": [{"key": WORK_KEY, "value": WORK_VALUE}],
    },
    "paths": [
        {"id": "acked", "title": "路径甲 · 父进程已经收到目标批回执",
         "cut": "after-target-receipt"},
        {"id": "durable-unacked", "title": "路径乙 · 目标批已完整持久但回执尚未到达",
         "cut": "after-target-durable-before-receipt"},
        {"id": "partial-record", "title": "路径丙 · 目标批尚未形成完整持久记录",
         "cut": "mid-target-frame"},
    ],
    "batch_budget": BUDGET_BATCHES,
    "time_budget_ms": TIME_BUDGET_MS,
}

# 证据文件名（相对 <group>/evidence/paths/<path>/）。
F_SEED_RECEIPT = "seed-receipt.json"
F_TARGET_RECEIPT = "target-receipt.json"
F_CUT_READY = "cut-ready.json"
F_WAL_AT_CUT = "wal-at-cut.json"
F_FIRST_OPEN = "first-open.json"
F_COVER_RECEIPT = "cover-receipt.json"
F_SECOND_OPEN = "second-open.json"
F_ADJUDICATION = "adjudication.json"


# --------------------------------------------------------------------------- #
# 子进程管道
# --------------------------------------------------------------------------- #

class JsonlWorker:
    """驱动一个 matrix_worker cut 子进程：后台线程按行收集 JSON 事件。"""

    def __init__(self, argv):
        self.proc = subprocess.Popen(
            argv, cwd=PROJECT_ROOT, stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self._queue: queue.Queue = queue.Queue()
        self._stderr: list[bytes] = []
        self._stdout_thread = threading.Thread(target=self._pump_stdout, daemon=True)
        self._stderr_thread = threading.Thread(target=self._pump_stderr, daemon=True)
        self._stdout_thread.start()
        self._stderr_thread.start()
        self.extra_events: list[dict] = []

    def _pump_stdout(self):
        try:
            for raw in self.proc.stdout:
                line = raw.strip()
                if not line:
                    continue
                try:
                    self._queue.put(("event", decode(line)))
                except Exception as exc:  # 协议被破坏时留给父进程报错
                    self._queue.put(("bad", f"输出无法解析：{exc} :: {line[:200]!r}"))
        finally:
            self._queue.put(("eof", None))

    def _pump_stderr(self):
        try:
            self._stderr.append(self.proc.stderr.read())
        except Exception:
            pass

    def _next_message(self, timeout):
        try:
            kind, payload = self._queue.get(timeout=timeout)
        except queue.Empty as exc:
            raise TimeoutError(f"等待演练子进程事件超时（{timeout}s）；stderr：{self.stderr_text()[-500:]}") from exc
        if kind == "bad":
            raise RuntimeError(payload)
        if kind == "eof":
            raise RuntimeError(f"演练子进程提前结束 rc={self.proc.returncode}；stderr：{self.stderr_text()[-800:]}")
        return payload

    def wait_event(self, event, timeout=20.0):
        deadline = monotonic() + timeout
        while True:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError(f"等待事件 {event} 超时；已收事件：{[e.get('event') for e in self.extra_events]}")
            message = self._next_message(remaining)
            if message.get("event") == event:
                return message
            self.extra_events.append(message)

    def stderr_text(self):
        return b"".join(self._stderr).decode("utf-8", "replace")

    def kill(self):
        if self.proc.poll() is None:
            self.proc.kill()
        try:
            return self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            return self.proc.wait(timeout=5)

    def close(self):
        for thread in (self._stdout_thread, self._stderr_thread):
            thread.join(timeout=2)
        for stream in (self.proc.stdin, self.proc.stdout, self.proc.stderr):
            try:
                if stream is not None:
                    stream.close()
            except OSError:
                pass


def run_once(args, timeout=20.0):
    """运行一次性 worker（inspect/cover），返回最后一行 JSON 事件。"""
    process = subprocess.run(
        [sys.executable, "-m", WORKER_MODULE, *args],
        cwd=PROJECT_ROOT, stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    if process.returncode != 0:
        raise RuntimeError(
            f"matrix_worker {' '.join(args)} 失败 rc={process.returncode}："
            f"{process.stderr.decode('utf-8', 'replace')[-800:]}")
    lines = [line for line in process.stdout.splitlines() if line.strip()]
    if not lines:
        raise RuntimeError(f"matrix_worker {' '.join(args)} 没有输出")
    return decode(lines[-1])


# --------------------------------------------------------------------------- #
# 独立磁盘证据
# --------------------------------------------------------------------------- #

def inspect_wal(root):
    """用项目自己的帧读取器独立解析杀进程后的当前 WAL，给出可复核帧证据。"""
    root = Path(root)
    catalog = Catalog.load(root)
    path = root / catalog.log
    file_size = path.stat().st_size
    frames = []
    tail = None
    error = None
    try:
        with path.open("rb") as stream:
            index = 0
            while True:
                offset = stream.tell()
                state, payload = read_frame(stream)
                if state != "frame":
                    tail = {"state": state, "offset": offset,
                            "tail_bytes": file_size - offset, "file_size": file_size}
                    break
                sequence, changes = decode(payload)
                frames.append({
                    "index": index,
                    "offset": offset,
                    "frame_bytes": HEADER.size + len(payload),
                    "sequence": sequence,
                    "ops": [[row[0], row[1]] for row in changes],
                    "crc": "ok",
                })
                index += 1
    except Exception as exc:  # 证据收集本身不应掩盖裁决所需信息
        error = f"{type(exc).__name__}: {exc}"
    return {"log": catalog.log, "file_size": file_size,
            "frames": frames, "tail": tail, "read_error": error}


def _scan_map(open_report):
    if not open_report:
        return {}
    # 既接受 inspect/cover 事件的 {"state":"opened","scan":{...}}，
    # 也接受提交后直接发出的扫描页 {"rows":[...]}。
    scan = open_report.get("scan") if open_report.get("state") == "opened" else open_report
    if not isinstance(scan, dict) or not isinstance(scan.get("rows"), list):
        return {}
    return {row["key"]: {"value": row["value"], "sequence": row["sequence"]}
            for row in scan["rows"]}


def _ops_match(frame_ops, changes):
    if len(frame_ops) != len(changes):
        return False
    by_key = {key: value for key, value in frame_ops}
    for change in changes:
        wanted = None if change.get("delete") else change["value"]
        if by_key.get(change["key"], "<缺失>") != wanted:
            return False
    return True


def _write_json(path: Path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=False),
                    encoding="utf-8")


def _read_json(path: Path):
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


# --------------------------------------------------------------------------- #
# 逐批裁决
# --------------------------------------------------------------------------- #

def adjudicate_path(path_id, plan, ev):
    """对一条路径的全部批次做证据裁决。ev 为收集到的证据字典。"""
    wal = ev["wal"]
    seed_map = _scan_map(ev.get("seed_scan"))
    first_map = _scan_map(ev["first_open"])
    second_map = _scan_map(ev["second_open"])
    batches = []

    seed_batch = plan["batches"][0]
    target_batch = plan["batches"][1]
    cover_batch = plan["batches"][2]
    seed_receipt = ev.get("seed_receipt") or {}
    target_receipt = ev.get("target_receipt")
    cover_receipt = ev.get("cover_receipt") or {}
    cut = ev.get("cut_ready") or {}
    coordinates = cut.get("coordinates") or {}

    # ---- 种子批（三条路径都真实提交并收到回执） ----
    seed_frame = next((f for f in wal["frames"]
                       if _ops_match(f["ops"], seed_batch["changes"])), None)
    seed_read_ok = (seed_map.get(KEY_A, {}).get("value") == SEED_A
                    and seed_map.get(KEY_B, {}).get("value") == SEED_B
                    and seed_map.get(KEY_C, {}).get("value") == SEED_C)
    seed_seq = seed_receipt.get("sequence")
    seed_confirmed = bool(seed_receipt) and seed_seq == (seed_frame or {}).get("sequence") and seed_read_ok
    batches.append({
        "external_id": seed_batch["external_id"], "role": "seed",
        "wal_sequence": seed_seq,
        "sequence_status": "admitted" if seed_confirmed else "unverified",
        "receipt_received": bool(seed_receipt),
        "verdict": "seed-confirmed" if seed_confirmed else "insufficient-evidence",
        "evidence_refs": [
            "seed-receipt.json: 父进程收到种子批回执 "
            f"sequence={seed_seq} count={seed_receipt.get('count')}",
            (f"wal-at-cut.json: 完整帧 seq={seed_frame['sequence']} "
             f"offset={seed_frame['offset']} {seed_frame['frame_bytes']}B crc=ok"
             if seed_frame else "wal-at-cut.json: 未找到种子帧"),
            f"seed-receipt.json#scan: 目标批之前的种子读键值齐全（{SEED_A}/{SEED_B}/{SEED_C}）"
            if seed_read_ok else "seed-receipt.json#scan: 种子读结果不符",
        ],
        "reasons": [] if seed_confirmed else ["种子批回执、WAL 帧与提交后即时读结果未能互相印证"],
    })

    # ---- 目标批：三种中断语义的核心裁决 ----
    candidate = next((f for f in wal["frames"]
                      if _ops_match(f["ops"], target_batch["changes"])), None)
    target_seq = candidate["sequence"] if candidate else None
    a_first = first_map.get(KEY_A, {}).get("value")
    b_first = first_map.get(KEY_B, {}).get("value")
    c_first = first_map.get(KEY_C)
    target_effect_visible = (a_first == TARGET_A and b_first == TARGET_B and c_first is None)
    seed_state_visible = (a_first == SEED_A and b_first == SEED_B
                          and (c_first or {}).get("value") == SEED_C)
    cut_route = bool(
        coordinates
        and candidate
        and coordinates.get("external_id") == target_batch["external_id"]
        and coordinates.get("sequence") == candidate["sequence"]
        and coordinates.get("frame_bytes") == candidate["frame_bytes"])

    target_refs = []
    if target_receipt:
        target_refs.append(
            f"target-receipt.json: 父进程已收到 {target_batch['external_id']} 回执 "
            f"sequence={target_receipt.get('sequence')} count={target_receipt.get('count')} "
            f"wal_bytes={target_receipt.get('wal_bytes')}")
    else:
        target_refs.append("target-receipt.json: 不存在 —— 父进程从未收到目标批回执")
    if candidate:
        target_refs.append(
            f"wal-at-cut.json: 目标操作对应完整帧 seq={candidate['sequence']} "
            f"offset={candidate['offset']} length={candidate['frame_bytes']}B crc=ok，"
            f"操作={json.dumps(candidate['ops'], ensure_ascii=False)}")
    else:
        tail = wal.get("tail") or {}
        target_refs.append(
            "wal-at-cut.json: 无匹配目标批的完整帧；尾部证据 "
            f"{json.dumps(tail, ensure_ascii=False)}")
    target_refs.append(
        f"first-open.json: 第一次重开（覆盖批之前）读到 "
        f"{KEY_A}={a_first!r}，{KEY_B}={b_first!r}，"
        f"{KEY_C}={'缺席（墓碑抑制）' if c_first is None else c_first.get('value')!r}")
    if coordinates:
        target_refs.append(
            f"cut-ready.json: 中断坐标 {json.dumps(coordinates, ensure_ascii=False)}")

    reasons = []
    if target_receipt and candidate and target_effect_visible \
            and target_receipt.get("sequence") == target_seq:
        target_verdict = "target-receipted-effective"
        sequence_status = "admitted"
    elif (not target_receipt) and candidate and target_effect_visible and cut_route:
        target_verdict = "target-unacked-effective"
        sequence_status = "admitted"
    elif (not candidate) and seed_state_visible and wal.get("tail") \
            and wal["tail"].get("state") == "torn-tail":
        target_verdict = "target-not-persisted"
        sequence_status = "partial-claim-discarded"
    else:
        target_verdict = "insufficient-evidence"
        sequence_status = "unresolved"
        if not target_receipt and not cut_route:
            reasons.append("缺少把进程外编号 R007-TARGET 关联到卷内帧的回执或中断坐标证据")
        if candidate is None and not (wal.get("tail") and wal["tail"].get("state") == "torn-tail"):
            reasons.append("WAL 中既无目标完整帧也无撕裂尾证据")
        if not target_effect_visible and not seed_state_visible:
            reasons.append("首次重开读数既不符合目标态也不符合种子态")
        if target_receipt and target_receipt.get("sequence") != target_seq:
            reasons.append("回执序号与 WAL 帧序号不一致")

    batches.append({
        "external_id": target_batch["external_id"], "role": "target",
        "wal_sequence": target_seq,
        "claimed_sequence": coordinates.get("claimed_sequence"),
        "sequence_status": sequence_status,
        "receipt_received": bool(target_receipt),
        "persisted_complete": bool(candidate),
        "effective_on_first_open": target_effect_visible,
        "verdict": target_verdict,
        "evidence_refs": target_refs,
        "reasons": reasons,
    })

    # ---- 覆盖批：第一次重开记录之后的一批三键覆盖写 ----
    second_values = {key: (second_map.get(key) or {}).get("value") for key in
                     (KEY_A, KEY_B, KEY_C)}
    cover_expected = {KEY_A: COVER_A, KEY_B: COVER_B, KEY_C: COVER_C}
    cover_effect_ok = second_values == cover_expected
    cover_seq = cover_receipt.get("sequence")
    cover_frame = next((f for f in wal["frames"]
                        if f["sequence"] == cover_seq), None)
    # 覆盖帧发生在杀进程之后的新进程里，不在 wal-at-cut 中；其证据是覆盖回执 + 第二次重开。
    cover_confirmed = bool(cover_receipt) and ev["second_open"].get("state") == "opened" \
        and cover_effect_ok
    batches.append({
        "external_id": cover_batch["external_id"], "role": "cover",
        "wal_sequence": cover_seq,
        "sequence_status": "admitted" if cover_confirmed else "unverified",
        "receipt_received": bool(cover_receipt),
        "verdict": "cover-confirmed" if cover_confirmed else "insufficient-evidence",
        "evidence_refs": [
            f"cover-receipt.json: 覆盖批回执 sequence={cover_seq} count={cover_receipt.get('count')}",
            "second-open.json: 第二次重开三键值="
            + json.dumps(second_values, ensure_ascii=False),
        ],
        "reasons": [] if cover_confirmed else ["覆盖批回执或第二次重开结果不符"],
        "followed_target_sequence": target_seq or coordinates.get("claimed_sequence"),
    })

    return {
        "batches": batches,
        "initial_read": {"values": {key: (seed_map.get(key) or {}).get("value")
                                    for key in (KEY_A, KEY_B, KEY_C)},
                         "sequences": {key: (seed_map.get(key) or {}).get("sequence")
                                      for key in (KEY_A, KEY_B, KEY_C)}},
        "seed_read": {key: (seed_map.get(key) or {}).get("value") for key in (KEY_A, KEY_B, KEY_C)},
        "first_read": {"values": {key: (first_map.get(key) or {}).get("value")
                                  for key in (KEY_A, KEY_B, KEY_C)},
                       "sequences": {key: (first_map.get(key) or {}).get("sequence")
                                      for key in (KEY_A, KEY_B, KEY_C)},
                       "head": ev["first_open"].get("head"),
                       "recovery": ev["first_open"].get("recovery")},
        "second_read": {"values": second_values,
                        "sequences": {key: (second_map.get(key) or {}).get("sequence")
                                     for key in (KEY_A, KEY_B, KEY_C)},
                        "head": ev["second_open"].get("head"),
                        "recovery": ev["second_open"].get("recovery")},
        "target_verdict": target_verdict,
    }


# --------------------------------------------------------------------------- #
# 证据抽除对照
# --------------------------------------------------------------------------- #

def _load_path_evidence(evdir: Path):
    seed_wrap = _read_json(evdir / F_SEED_RECEIPT)
    target_wrap = _read_json(evdir / F_TARGET_RECEIPT)
    cover_wrap = _read_json(evdir / F_COVER_RECEIPT)
    return {
        "seed_receipt": (seed_wrap or {}).get("receipt"),
        "seed_scan": (seed_wrap or {}).get("scan"),
        "target_receipt": (target_wrap or {}).get("receipt"),
        "cut_ready": _read_json(evdir / F_CUT_READY),
        "wal": _read_json(evdir / F_WAL_AT_CUT),
        "first_open": _read_json(evdir / F_FIRST_OPEN),
        "cover_receipt": (cover_wrap or {}).get("receipt"),
        "second_open": _read_json(evdir / F_SECOND_OPEN),
    }


def _run_ablation(group: Path, evidence_root: Path, path_reports: dict, plan):
    """复制甲路径卷与证据，删掉目标批关联回执后用同一裁决器重判。"""
    source_pid = "acked"
    source_volume = Path(path_reports[source_pid]["root"])
    source_ev = evidence_root / "paths" / source_pid
    ablation_dir = group / "ablation" / "acked-remove-target-receipt"
    volume_copy = ablation_dir / "volume"
    evidence_copy = ablation_dir / "evidence"
    shutil.copytree(source_volume, volume_copy)
    shutil.copytree(source_ev, evidence_copy)

    removed = evidence_copy / F_TARGET_RECEIPT
    if not removed.exists():
        raise RuntimeError("抽除对照缺少可删除的目标回执证据")
    removed_bytes = removed.stat().st_size
    removed.unlink()

    # 对复制出的卷做一次独立 WAL 解析，证明卷字节完好、变化只来自证据抽除。
    wal_copy = inspect_wal(volume_copy)
    ev_copy = _load_path_evidence(evidence_copy)
    ev_copy["wal"] = wal_copy
    adjudicated = adjudicate_path(source_pid, plan, ev_copy)
    by_id = {b["external_id"]: b for b in adjudicated["batches"]}
    target = by_id["R007-TARGET"]
    seed = by_id["R007-SEED"]
    cover = by_id["R007-COVER"]
    passed = (target["verdict"] == "insufficient-evidence"
              and seed["verdict"] == "seed-confirmed"
              and cover["verdict"] == "cover-confirmed")
    return {
        "name": "remove-target-correlation-receipt",
        "removed_evidence": f"evidence/paths/acked/{F_TARGET_RECEIPT}",
        "removed_bytes": removed_bytes,
        "copy_directory": str(ablation_dir),
        "rerun_wal_frames": len(wal_copy["frames"]),
        "target": {"external_id": "R007-TARGET",
                   "verdict": target["verdict"], "reasons": target["reasons"],
                   "disk_still_present": target.get("persisted_complete", False),
                   "first_open_effect_still_recorded": target.get("effective_on_first_open", False)},
        "other_batches": {"R007-SEED": seed["verdict"], "R007-COVER": cover["verdict"]},
        "passed": passed,
        "interpretation": (
            "卷内 WAL 与两次重开记录仍能证明存在一个目标形状的完整生效批次，"
            "但把进程外编号 R007-TARGET 关联到该卷内序号的回执证据被抽除后，"
            "裁决器不得替值班员补全关联，受影响批次必须显示证据不足。"),
    }


# --------------------------------------------------------------------------- #
# 主入口
# --------------------------------------------------------------------------- #

def _ms(t0):
    return round((monotonic() - t0) * 1000, 2)


def run_matrix(working_volume=None, keep=None):
    """运行整组三路径对照演练，返回可 JSON 序列化的完整报告。"""
    if keep is None:
        keep = os.environ.get("GW_R007_KEEP") == "1"
    plan = PLAN
    if keep:
        # 保留组目录供值班/复核人员检查证据树与抽除对照副本。
        group = Path(tempfile.mkdtemp(prefix="gw-r007-matrix-"))
        tempdir = None
    else:
        tempdir = TemporaryDirectory(prefix="gw-r007-matrix-")
        group = Path(tempdir.name)
    evidence_root = group / "evidence"
    evidence_root.mkdir(parents=True)
    _write_json(evidence_root / "plan.json", plan)

    t0 = monotonic()
    write_log: list[dict] = []
    path_reports: dict[str, dict] = {}
    work_state = {"done": False, "record": None}

    try:
        for pid in PATH_ORDER:
            path_plan = next(p for p in plan["paths"] if p["id"] == pid)
            root = group / "paths" / pid
            root.mkdir(parents=True)
            evdir = evidence_root / "paths" / pid
            evdir.mkdir(parents=True)
            report = _drive_path(pid, path_plan, plan, root, evdir, t0,
                                 write_log, working_volume, work_state)
            path_reports[pid] = report

        # ---- 三路径第二次重开对账 ----
        convergence_maps = {
            pid: path_reports[pid]["second_read"]["values"] for pid in PATH_ORDER
        }
        key_sets_equal = all(set(m) == {KEY_A, KEY_B, KEY_C} for m in convergence_maps.values())
        values_equal = len({json.dumps(m, sort_keys=True, ensure_ascii=False)
                            for m in convergence_maps.values()}) == 1
        expected_cover = {KEY_A: COVER_A, KEY_B: COVER_B, KEY_C: COVER_C}
        converge_expected = all(m == expected_cover for m in convergence_maps.values())
        convergence = {
            "compared_keys": [KEY_A, KEY_B, KEY_C],
            "second_open_values": convergence_maps,
            "key_sets_equal": key_sets_equal,
            "values_equal": values_equal,
            "equals_cover_batch": converge_expected,
            "passed": key_sets_equal and values_equal and converge_expected,
            "sequence_note": (
                "键与值三条路径完全一致；但卷内序号不必相同；路径丙目标批未占号，"
                "覆盖批在该卷取得序号 2，甲/乙路径覆盖批为序号 3。"),
        }

        # ---- 双编号对照 ----
        numbering_rows = []
        for pid in PATH_ORDER:
            for batch in path_reports[pid]["batches"]:
                numbering_rows.append({
                    "path": pid, "path_title": path_reports[pid]["title"],
                    "external_id": batch["external_id"], "role": batch["role"],
                    "wal_sequence": batch.get("wal_sequence"),
                    "claimed_sequence": batch.get("claimed_sequence"),
                    "sequence_status": batch.get("sequence_status"),
                    "receipt_received": batch["receipt_received"],
                    "verdict": batch["verdict"],
                })
        seq_reuse = [{
            "path": "partial-record", "number": 2,
            "meaning_in_path": "R007-COVER（覆盖批）取得的卷内序号",
            "target_claim": "R007-TARGET 的不完整帧自称序号 2，恢复时作为尾帧截除、未获承认",
        }]
        numbering = {
            "rule": plan["external_numbering"],
            "rows": numbering_rows,
            "sequence_reuse": seq_reuse,
            "distinguished": True,
        }

        # ---- 证据抽除对照 ----
        ablation = _run_ablation(group, evidence_root, path_reports, plan)

        # 计时窗口覆盖到最后一次重开、对账与证据抽除对照完成。
        elapsed_ms = round((monotonic() - t0) * 1000, 2)

        # ---- 自检清单 ----
        checks = _build_checks(plan, path_reports, convergence, numbering,
                               ablation, write_log, elapsed_ms, work_state)
        report = {
            "drill": MATRIX_ID,
            "case": MATRIX_CASE,
            "generated_at": _timestamp(),
            "timing": {"elapsed_ms": elapsed_ms, "budget_ms": TIME_BUDGET_MS,
                       "within_budget": elapsed_ms <= TIME_BUDGET_MS,
                       "window_start": "首个 cut 子进程启动前"},
            "plan": plan,
            "group_directory": str(group),
            "batch_budget": {"limit": BUDGET_BATCHES, "written": len(write_log),
                             "writes": write_log, "within_budget": len(write_log) <= BUDGET_BATCHES},
            "working_volume": work_state["record"],
            "paths": path_reports,
            "convergence": convergence,
            "numbering": numbering,
            "ablation": ablation,
            "summary": _build_summary(path_reports),
            "checks": checks,
            "ok": all(check["ok"] for check in checks),
        }
        _write_json(evidence_root / "report.json", report)
        return report
    finally:
        if tempdir is not None:
            tempdir.cleanup()


def _timestamp():
    import time
    return time.strftime("%Y-%m-%dT%H:%M:%S%z")


def _drive_path(pid, path_plan, plan, root, evdir, t0, write_log,
                working_volume, work_state):
    mode = pid  # worker 模式名与路径 id 一致
    timeline = {}
    worker = JsonlWorker([sys.executable, "-m", WORKER_MODULE,
                          "cut", str(root), mode])
    target_receipt_event = None
    try:
        seeded = worker.wait_event("seeded", timeout=20)
        timeline["seeded_ms"] = _ms(t0)
        seed_receipt = seeded["receipt"]
        _write_json(evdir / F_SEED_RECEIPT,
                    {"external_id": "R007-SEED", "at_ms": timeline["seeded_ms"],
                     "receipt": seed_receipt, "scan": seeded["scan"]})
        write_log.append({"scope": "isolated", "path": pid,
                          "external_id": "R007-SEED", "kind": "commit",
                          "wal_sequence": seed_receipt["sequence"],
                          "count": seed_receipt["count"], "at_ms": timeline["seeded_ms"]})

        if pid == "acked":
            receipt_event = worker.wait_event("receipt", timeout=20)
            target_receipt_event = receipt_event
            target_receipt = receipt_event["receipt"]
            timeline["target_receipt_ms"] = _ms(t0)
            _write_json(evdir / F_TARGET_RECEIPT,
                        {"external_id": "R007-TARGET",
                         "at_ms": timeline["target_receipt_ms"],
                         "receipt": target_receipt})
            write_log.append({"scope": "isolated", "path": pid,
                              "external_id": "R007-TARGET", "kind": "commit",
                              "wal_sequence": target_receipt["sequence"],
                              "count": target_receipt["count"],
                              "at_ms": timeline["target_receipt_ms"]})
        elif pid == "durable-unacked":
            # 目标批已在子进程内提交完成，但没有 receipt 事件；记账仍计入目标批写。
            write_log.append({"scope": "isolated", "path": pid,
                              "external_id": "R007-TARGET", "kind": "commit-durable-unacked",
                              "wal_sequence": 2, "count": 3,
                              "at_ms": None})
        else:
            write_log.append({"scope": "isolated", "path": pid,
                              "external_id": "R007-TARGET", "kind": "partial-frame",
                              "wal_sequence": None, "count": 3,
                              "at_ms": None})

        cut_ready = worker.wait_event("cut-ready", timeout=20)
        timeline["cut_ready_ms"] = _ms(t0)
        _write_json(evdir / F_CUT_READY, cut_ready)

        # 看到隔离演练抵达待中断阶段：若注入了正常工作卷，立即做一笔确认写。
        if working_volume is not None and not work_state["done"]:
            work_changes = plan["working_write"]["changes"]
            work_receipt = working_volume.commit(work_changes)
            work_at = _ms(t0)
            work_state["done"] = True
            work_state["record"] = {
                "external_id": plan["working_write"]["external_id"],
                "receipt": work_receipt, "at_ms": work_at,
                "during_path": pid, "cut": cut_ready.get("cut"),
                "confirmed": True,
                "evidence": "工作卷 Volume.commit 正常返回耐久回执（经 HTTP 入口时即服务卷）"}
            write_log.append({"scope": "working-volume", "path": None,
                              "external_id": plan["working_write"]["external_id"],
                              "kind": "commit", "wal_sequence": work_receipt["sequence"],
                              "count": work_receipt["count"], "at_ms": work_at})
            timeline["working_write_ms"] = work_at

        exit_code = worker.kill()
        timeline["killed_ms"] = _ms(t0)
        timeline["exit_code"] = exit_code
    finally:
        # 幂等兜底：无论正常终止还是等待超时/协议异常，都不留下待中断子进程。
        worker.kill()
        worker.close()

    if exit_code != -9:
        raise RuntimeError(f"路径 {pid} 子进程未被 SIGKILL 终止：rc={exit_code}")

    # 杀进程后独立解析 WAL（保留丙路径的撕裂尾证据，必须在首次重开截尾之前）。
    wal_evidence = inspect_wal(root)
    _write_json(evdir / F_WAL_AT_CUT, wal_evidence)
    timeline["wal_inspected_ms"] = _ms(t0)

    # 第一次重开：先记录读到的结果。
    first_open = run_once(["inspect", str(root)])
    timeline["first_open_ms"] = _ms(t0)
    _write_json(evdir / F_FIRST_OPEN, first_open)

    # 再提交覆盖批（新进程、真实提交路径），覆盖目标批所涉三个键。
    cover_done = run_once(["cover", str(root), "R007-COVER"])
    cover_receipt = cover_done["receipt"]
    timeline["cover_ms"] = _ms(t0)
    _write_json(evdir / F_COVER_RECEIPT,
                {"external_id": "R007-COVER", "at_ms": timeline["cover_ms"],
                 "receipt": cover_receipt})
    write_log.append({"scope": "isolated", "path": pid,
                      "external_id": "R007-COVER", "kind": "commit",
                      "wal_sequence": cover_receipt["sequence"],
                      "count": cover_receipt["count"], "at_ms": timeline["cover_ms"]})

    # 第二次重开：核对覆盖后的可见键值。
    second_open = run_once(["inspect", str(root)])
    timeline["second_open_ms"] = _ms(t0)
    _write_json(evdir / F_SECOND_OPEN, second_open)

    ev = {
        "seed_receipt": seeded["receipt"],
        "seed_scan": seeded["scan"],
        "target_receipt": target_receipt_event["receipt"] if target_receipt_event else None,
        "cut_ready": cut_ready,
        "wal": wal_evidence,
        "first_open": first_open,
        "cover_receipt": cover_receipt,
        "second_open": second_open,
    }
    adjudicated = adjudicate_path(pid, plan, ev)
    _write_json(evdir / F_ADJUDICATION, adjudicated)

    return {
        "id": pid,
        "title": path_plan["title"],
        "cut": path_plan["cut"],
        "root": str(root),
        "child_pid": cut_ready.get("pid"),
        "exit_code": exit_code,
        "timeline_ms": timeline,
        "evidence_dir": str(evdir),
        **adjudicated,
    }


def _build_checks(plan, path_reports, convergence, numbering, ablation,
                  write_log, elapsed_ms, work_state):
    def check(cid, name, ok, detail):
        return {"id": cid, "name": name, "ok": bool(ok), "detail": detail}

    checks = []

    seed_maps = {pid: path_reports[pid]["seed_read"] for pid in PATH_ORDER}
    seed_same = all(m == next(iter(seed_maps.values())) for m in seed_maps.values())
    seed_seq_ok = all(b["wal_sequence"] == 1 for pid in PATH_ORDER
                      for b in path_reports[pid]["batches"] if b["role"] == "seed")
    checks.append(check("same-initial-data", "三条路径使用相同初始数据",
                        seed_same and seed_seq_ok,
                        f"各种子批卷内序号均为 1，首次重开前种子读数一致：{json.dumps(seed_maps, ensure_ascii=False)}"))

    checks.append(check("real-sigkill", "三个目标中断点都实际 SIGKILL 子进程",
                        all(path_reports[pid]["exit_code"] == -9 for pid in PATH_ORDER),
                        "exit_code=" + json.dumps({pid: path_reports[pid]["exit_code"] for pid in PATH_ORDER})))

    a = path_reports["acked"]
    b = path_reports["durable-unacked"]
    c = path_reports["partial-record"]
    ta = next(x for x in a["batches"] if x["external_id"] == "R007-TARGET")
    tb = next(x for x in b["batches"] if x["external_id"] == "R007-TARGET")
    tc = next(x for x in c["batches"] if x["external_id"] == "R007-TARGET")

    checks.append(check("path-acked-receipt", "甲路径：父进程已收到回执且批次完整生效",
                        ta["verdict"] == "target-receipted-effective" and ta["receipt_received"]
                        and ta["wal_sequence"] == 2,
                        f"verdict={ta['verdict']}；回执序号={ta['wal_sequence']}；首次读={json.dumps(a['first_read']['values'], ensure_ascii=False)}"))

    checks.append(check("path-durable-unacked", "乙路径：回执未达但完整持久且重开生效",
                        tb["verdict"] == "target-unacked-effective" and not tb["receipt_received"]
                        and tb["persisted_complete"] and tb["effective_on_first_open"],
                        f"verdict={tb['verdict']}；完整帧序号={tb['wal_sequence']}；"
                        f"首次读={json.dumps(b['first_read']['values'], ensure_ascii=False)}"))

    c_first_recovery = c["first_read"]["recovery"] or {}
    c_second_recovery = c["second_read"]["recovery"] or {}
    checks.append(check("path-partial-incomplete", "丙路径：目标批无完整持久记录，首次重开回到种子态",
                        tc["verdict"] == "target-not-persisted"
                        and not tc["persisted_complete"]
                        and c_first_recovery.get("tail_bytes", 0) > 0
                        and c_second_recovery.get("tail_bytes", 0) == 0
                        and c["first_read"]["values"] == {KEY_A: SEED_A, KEY_B: SEED_B, KEY_C: SEED_C},
                        f"verdict={tc['verdict']}；首次打开 tail_bytes={c_first_recovery.get('tail_bytes')}；"
                        f"第二次打开 tail_bytes={c_second_recovery.get('tail_bytes')}（尾帧已幂等截除）"))

    order_ok = all(
        path_reports[pid]["timeline_ms"].get("first_open_ms", 0)
        < path_reports[pid]["timeline_ms"].get("cover_ms", 0)
        < path_reports[pid]["timeline_ms"].get("second_open_ms", 0)
        for pid in PATH_ORDER)
    checks.append(check("read-before-cover", "每条路径第一次重开先记录，再提交覆盖批，最后第二次重开",
                        order_ok,
                        json.dumps({pid: {k: path_reports[pid]["timeline_ms"].get(k)
                                          for k in ("cut_ready_ms", "first_open_ms", "cover_ms", "second_open_ms")}
                                    for pid in PATH_ORDER}, ensure_ascii=False)))

    cover_shape = [row["key"] for row in plan["batches"][2]["changes"]]
    checks.append(check("cover-covers-target-keys", "覆盖批一批写入目标批涉及的全部三个键",
                        set(cover_shape) == {KEY_A, KEY_B, KEY_C}
                        and all(x["verdict"] == "cover-confirmed"
                                for pid in PATH_ORDER for x in path_reports[pid]["batches"]
                                if x["role"] == "cover"),
                        f"覆盖键={cover_shape}"))

    checks.append(check("convergence", "第二次重开三条路径可见键和值完全一致",
                        convergence["passed"],
                        json.dumps(convergence["second_open_values"], ensure_ascii=False)))

    reuse_row = next(r for r in numbering["rows"]
                     if r["path"] == "partial-record" and r["external_id"] == "R007-COVER")
    target_c = next(r for r in numbering["rows"]
                    if r["path"] == "partial-record" and r["external_id"] == "R007-TARGET")
    checks.append(check("dual-numbering", "进程外编号与卷内序号双编号区分，序号复用可辨",
                        numbering["distinguished"]
                        and reuse_row["wal_sequence"] == 2
                        and target_c["wal_sequence"] is None
                        and next(r for r in numbering["rows"]
                                 if r["path"] == "acked" and r["external_id"] == "R007-TARGET")["wal_sequence"] == 2
                        and next(r for r in numbering["rows"]
                                 if r["path"] == "acked" and r["external_id"] == "R007-COVER")["wal_sequence"] == 3,
                        "丙路径 R007-TARGET 未占序号、R007-COVER=seq2；甲/乙 R007-TARGET=seq2、R007-COVER=seq3"))

    work = work_state.get("record")
    work_timeline_ok = bool(work and work.get("confirmed") and work["receipt"]["sequence"] >= 1
                            and work["during_path"] == "acked")
    checks.append(check("working-volume-ack", "隔离演练抵达待中断阶段时，正常工作卷有一笔写获得确认",
                        work_timeline_ok,
                        json.dumps(work, ensure_ascii=False) if work else "工作卷写入未发生"))

    checks.append(check("batch-budget", f"短写批次合计不超过 {BUDGET_BATCHES} 批",
                       len(write_log) <= BUDGET_BATCHES,
                       f"实际 {len(write_log)} 批：" + ", ".join(
                           f"{w['scope']}/{w['path'] or '-'}:{w['external_id']}" for w in write_log)))

    checks.append(check("time-budget", f"从第一条演练启动到对账完成不超过 {TIME_BUDGET_MS}ms",
                       elapsed_ms <= TIME_BUDGET_MS, f"演练窗口 {elapsed_ms} ms"))

    checks.append(check("ablation-insufficient-evidence",
                        "抽除关联证据后受影响批次显示证据不足，其余批次仍可判定",
                        ablation["passed"],
                        f"删除 {ablation['removed_evidence']} 后 "
                        f"R007-TARGET={ablation['target']['verdict']}；"
                        f"其余={json.dumps(ablation['other_batches'], ensure_ascii=False)}"))

    checks.append(check("all-reopens-opened", "六条重开进程（每路径两次）均成功打开卷",
                        all(path_reports[pid]["first_read"]["head"] is not None
                            and path_reports[pid]["second_read"]["head"] is not None
                            for pid in PATH_ORDER),
                        "first/second open state=opened"))
    return checks


def _build_summary(path_reports):
    labels = {
        "target-receipted-effective": "已收到回执，批次完整生效",
        "target-unacked-effective": "未收到回执，但批次完整持久且重开生效",
        "target-not-persisted": "未收到回执，且批次未形成完整持久记录",
        "insufficient-evidence": "证据不足，无法关联",
    }
    summary = []
    for pid in PATH_ORDER:
        report = path_reports[pid]
        target = next(b for b in report["batches"] if b["external_id"] == "R007-TARGET")
        summary.append({
            "path": pid, "title": report["title"],
            "external_id": "R007-TARGET",
            "receipt": "received" if target["receipt_received"] else "not-received",
            "persisted_complete": target.get("persisted_complete", False),
            "effective_on_reopen": target.get("effective_on_first_open", False),
            "verdict": target["verdict"],
            "verdict_text": labels.get(target["verdict"], target["verdict"]),
            "evidence": target["evidence_refs"],
        })
    return summary


# --------------------------------------------------------------------------- #
# 客户端校验与文本渲染
# --------------------------------------------------------------------------- #

def verify_report(report):
    """供示例/调用方在拿到报告后做硬性校验，返回问题列表（空列表表示全部通过）。"""
    problems = []
    for check in report.get("checks", []):
        if not check.get("ok"):
            problems.append(f"{check['id']} 未通过：{check.get('detail', '')}")
    if not report.get("ok"):
        problems.append("报告 ok=false")
    timing = report.get("timing", {})
    if timing.get("elapsed_ms", 0) > TIME_BUDGET_MS:
        problems.append(f"演练窗口 {timing.get('elapsed_ms')}ms 超过 {TIME_BUDGET_MS}ms")
    if report.get("batch_budget", {}).get("written", 0) > BUDGET_BATCHES:
        problems.append("短写批次超过预算")
    if not report.get("convergence", {}).get("passed"):
        problems.append("三路径第二次重开未对账一致")
    if not report.get("ablation", {}).get("passed"):
        problems.append("证据抽除对照未呈现证据不足")
    return problems


def render_text(report):
    """渲染值班可读的逐批裁定文本（同时作为可复核输出）。"""
    lines = []
    lines.append("=== 砾汛 R007 三路径回执对照恢复演练 ===")
    timing = report["timing"]
    budget = report["batch_budget"]
    lines.append(f"演练窗口 {timing['elapsed_ms']} ms（上限 {timing['budget_ms']} ms，"
                 f"{'达标' if timing['within_budget'] else '超时'}）｜"
                 f"短写 {budget['written']}/{budget['limit']} 批｜"
                 f"组目录 {report.get('group_directory')}")
    work = report.get("working_volume")
    if work:
        lines.append(f"正常工作卷：{work['external_id']} 已获确认 sequence="
                     f"{work['receipt']['sequence']}（发生于 {work['during_path']} 路径待中断阶段 "
                     f"{work['at_ms']} ms）")
    verdict_text = {
        "target-receipted-effective": "★ 裁定：父进程已收到回执，目标批完整生效",
        "target-unacked-effective": "★ 裁定：回执未到达，但 WAL 完整持久且重开已生效",
        "target-not-persisted": "★ 裁定：目标批只有撕裂尾帧，未完整生效",
        "insufficient-evidence": "★ 裁定：证据不足",
    }
    for item in report["summary"]:
        lines.append("")
        lines.append(f"-- {item['path']} · {item['title']}")
        lines.append(f"   目标批 {item['external_id']}：回执={item['receipt']}；"
                     f"完整持久={item['persisted_complete']}；首次重开生效={item['effective_on_reopen']}")
        lines.append(f"   {verdict_text.get(item['verdict'], item['verdict'])}")
        for ref in item["evidence"]:
            lines.append(f"   证据· {ref}")
    conv = report["convergence"]
    lines.append("")
    lines.append("-- 第二次重开对账（三路径键值一致）")
    for key in conv["compared_keys"]:
        values = {pid: conv["second_open_values"][pid][key] for pid in PATH_ORDER}
        lines.append(f"   {key}: " + " | ".join(f"{pid}={value!r}" for pid, value in values.items()))
    lines.append(f"   对账结论：{'一致 ✓' if conv['passed'] else '不一致 ✗'}")
    lines.append("")
    lines.append("-- 双编号（进程外编号 vs 卷内序号）")
    for row in report["numbering"]["rows"]:
        seq = row["wal_sequence"] if row["wal_sequence"] is not None else (
            f"自称{row['claimed_sequence']}/未承认" if row.get("claimed_sequence") else "—")
        lines.append(f"   {row['path']:<20} {row['external_id']:<14} {row['role']:<6} "
                     f"卷内序号={seq!s:<18} 回执={'有' if row['receipt_received'] else '无'} "
                     f"裁定={row['verdict']}")
    for note in report["numbering"]["sequence_reuse"]:
        lines.append(f"   序号复用：{note['path']} 中序号 {note['number']} 属于 {note['meaning_in_path']}；"
                     f"{note['target_claim']}")
    abl = report["ablation"]
    lines.append("")
    lines.append("-- 证据抽除对照")
    lines.append(f"   删除证据：{abl['removed_evidence']}（{abl['removed_bytes']} B）")
    lines.append(f"   复制卷重解析帧数={abl['rerun_wal_frames']}；"
                 f"受影响批次 {abl['target']['external_id']} → {abl['target']['verdict']}")
    for reason in abl["target"]["reasons"]:
        lines.append(f"   不足原因：{reason}")
    lines.append(f"   其余批次：{json.dumps(abl['other_batches'], ensure_ascii=False)}；"
                 f"对照{'通过 ✓' if abl['passed'] else '未通过 ✗'}")
    lines.append("")
    lines.append("-- 自检清单")
    for check in report["checks"]:
        lines.append(f"   [{'✓' if check['ok'] else '✗'}] {check['id']}: {check['name']}")
    lines.append("")
    lines.append(f"总判定：{'全部通过 ✓' if report['ok'] else '存在未通过项 ✗'}")
    return "\n".join(lines)
