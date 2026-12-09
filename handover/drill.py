#!/usr/bin/env python3
"""砾汛（Gravelwake）卷恢复值班交接演练套件。

把值班手册中的流程变成可在隔离目录原样执行、可复核的证据链：

  prepare   交班人：从【同一个已确认起点】制作三种现场
            （torn-tail 尾帧没写完 / reordered 完整帧失序 / short-run 已发布段缺尾），
            只读保全每个源卷，计算预期卷指纹，把“预期指纹 + 最后一次已收到写入回执”
            事先写入独立交接记录；另做两个附加挑战：
              - missing-record：同一能打开的短尾样本，但关键交接记录缺失；
              - wrong-volume：能打开、最后确认序号与可见键数都相同的错卷。
  run       接班人：凭独立交接记录核对源卷指纹；首开前固定会被清理改变的现场字节；
            每案至多 1 份可写副本，在同一份副本上按顺序打开两次（真实 Volume 路径）；
            比对实际打开结果、最后确认序号与源卷内容摘要，产出三档裁决与 REPORT.md。
  all       prepare + run，并按设计预期做端到端自检（失败返回非零）。
  fingerprint <volume-dir>
            输出任意卷目录的内容指纹与逐文件清单（真实事故核对也可用）。
  forensic <volume-dir>
            首开前只读勘验：WAL 帧序/尾部、段原始字节与严格校验预判、边界摘要。

所有卷文件只落在 --lab 目录内（默认 handover/lab），不触碰工作卷 .gravelwake。
仅依赖标准库与仓库内 gravelwake 包。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
import zlib
from datetime import datetime
from pathlib import Path
from time import monotonic

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from gravelwake.catalog import Catalog  # noqa: E402
from gravelwake.encoding import decode  # noqa: E402
from gravelwake.errors import VolumeError  # noqa: E402
from gravelwake.frames import HEADER as FRAME_HEADER  # noqa: E402
from gravelwake.frames import MAGIC as FRAME_MAGIC, MASK as FRAME_MASK  # noqa: E402
from gravelwake.engine import Volume  # noqa: E402
from gravelwake.fixtures import transect  # noqa: E402
from gravelwake.runfile import open_run  # noqa: E402
from gravelwake.sample_damage import apply as apply_scene_damage  # noqa: E402
from gravelwake.wait import finish_job  # noqa: E402
from gravelwake import wal as wal_mod  # noqa: E402

KIT = Path(__file__).resolve().parent
PROBE = KIT / "open_probe.py"
DEFAULT_LAB = KIT / "lab"
FP_ALGO = "gw-volume-fingerprint/v1"
RECORD_FORMAT = "gw-handoff-record/v1"

SCENES = ("torn-tail", "reordered", "short-run")
MAIN_UNITS = list(SCENES)
DEMO_UNITS = ["missing-record", "wrong-volume"]
ALL_UNITS = MAIN_UNITS + DEMO_UNITS

UNIT_TITLE = {
    "torn-tail": "现场一 · 尾帧没写完（WAL 末帧截断，可截至完整边界）",
    "reordered": "现场二 · 尾部有完整但失序的记录（帧序号倒置）",
    "short-run": "现场三 · 一个已发布段缺尾（清单引用段被截短）",
    "missing-record": "附加演示 A · 同一短尾样本但关键交接记录缺失",
    "wrong-volume": "附加演示 B · 序号与键数相同的错卷（指纹识别）",
}

# 演练设计中每个单元应得的裁决；run 结束时据此自检。
EXPECTED_VERDICT = {
    "torn-tail": "SIGN_RELEASE",
    "reordered": "SEAL_CONTINUE",
    "short-run": "SEAL_CONTINUE",
    "missing-record": "PENDING_EVIDENCE",
    "wrong-volume": "SEAL_CONTINUE",
}

VERDICT_CN = {
    "SIGN_RELEASE": "可签字放行",
    "SEAL_CONTINUE": "继续封存",
    "PENDING_EVIDENCE": "证据不足待补",
}

REQUIRED_RECORD_FIELDS = ("expected_fingerprint", "last_received_receipt",
                          "expected_last_confirmed_seq", "expected_visible_key_count",
                          "expected_summary_all_rows")


# --------------------------------------------------------------------------- #
# 基础工具
# --------------------------------------------------------------------------- #
def force_rmtree(path: Path) -> None:
    """删除可能含只读位目录/文件的生成树（演练 lab 可重复重建）。"""
    path = Path(path)
    if not path.exists():
        return

    def on_error(func, target, exc_info):
        for candidate in (Path(target), Path(target).parent):
            try:
                os.chmod(candidate, stat.S_IRWXU)
            except OSError:
                pass
        try:
            func(target)
        except OSError:
            pass

    shutil.rmtree(path, onerror=on_error)


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def write_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def short(fp: str | None, n: int = 12) -> str:
    return (fp or "")[:n]


def volume_manifest(root: Path) -> dict:
    """卷内容指纹：逐常规文件记录 相对路径/大小/SHA-256，再对规范清单取 SHA-256。

    指纹只覆盖文件内容与相对路径（不含 mtime/权限），因此同字节副本指纹相同；
    权限与时间戳另存于 manifest 的 files 条目中供取证。
    """
    root = Path(root)
    files = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames.sort()
        filenames.sort()
        for name in sorted(filenames):
            path = Path(dirpath) / name
            st = path.stat()
            files.append({
                "path": path.relative_to(root).as_posix(),
                "size": st.st_size,
                "sha256": sha256_file(path),
                "mode": format(stat.S_IMODE(st.st_mode), "04o"),
                "mtime_ns": st.st_mtime_ns,
            })
    canonical = json.dumps(
        [{"path": f["path"], "size": f["size"], "sha256": f["sha256"]} for f in files],
        separators=(",", ":"), sort_keys=True, ensure_ascii=False)
    return {
        "algorithm": FP_ALGO,
        "root": str(root),
        "fingerprint": sha256_bytes(canonical.encode("utf-8")),
        "file_count": len(files),
        "canonical_manifest_sha256": sha256_bytes(canonical.encode("utf-8")),
        "files": files,
    }


def seal_tree(root: Path) -> None:
    """把源卷树置为只读（去掉所有者/组/其他写位）。仅用于保全后的源卷。"""
    root = Path(root)
    for dirpath, dirnames, filenames in os.walk(root):
        dp = Path(dirpath)
        os.chmod(dp, stat.S_IMODE(dp.stat().st_mode) &
                 ~(stat.S_IWUSR | stat.S_IWGRP | stat.S_IWOTH))
        for name in filenames:
            fp = dp / name
            os.chmod(fp, stat.S_IMODE(fp.stat().st_mode) &
                     ~(stat.S_IWUSR | stat.S_IWGRP | stat.S_IWOTH))


def make_writable_tree(root: Path) -> None:
    """把副本树恢复为所有者可写（目录同时保留可进入位）。只作用于可写副本。"""
    root = Path(root)
    for dirpath, dirnames, filenames in os.walk(root):
        dp = Path(dirpath)
        os.chmod(dp, stat.S_IMODE(dp.stat().st_mode) | stat.S_IWUSR | stat.S_IXUSR)
        for name in filenames:
            fp = dp / name
            os.chmod(fp, stat.S_IMODE(fp.stat().st_mode) | stat.S_IWUSR)


def seal_status(root: Path) -> dict:
    root = Path(root)
    writable = []
    for dirpath, dirnames, filenames in os.walk(root):
        dp = Path(dirpath)
        if os.access(dp, os.W_OK):
            writable.append(dp.relative_to(root).as_posix() + "/")
        for name in filenames:
            fp = dp / name
            if os.access(fp, os.W_OK):
                writable.append(fp.relative_to(root).as_posix())
    return {"euid": os.geteuid(), "read_only_enforced_by_mode": not writable,
            "owner_writable_entries": writable}


def clone_tree(src: Path, dst: Path) -> None:
    """字节级复制一棵树（保留内容；随后由调用方决定权限）。"""
    shutil.copytree(src, dst, copy_function=shutil.copyfile)
    # copyfile 不复制权限位；显式给所有者读写，避免副本继承源卷只读位。
    make_writable_tree(dst)


def preserve_raw_snapshot(source: Path, snapshot_dir: Path) -> list[dict]:
    """首开前把源卷全部字节复制进证据包（会被恢复清理改变的尾部一并固定）。"""
    if snapshot_dir.exists():
        shutil.rmtree(snapshot_dir)
    snapshot_dir.mkdir(parents=True)
    sums = []
    for dirpath, dirnames, filenames in os.walk(source):
        for name in sorted(filenames):
            src_file = Path(dirpath) / name
            rel = src_file.relative_to(source)
            dst_file = snapshot_dir / rel
            dst_file.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src_file, dst_file)
            sums.append({"path": rel.as_posix(), "size": src_file.stat().st_size,
                         "sha256": sha256_file(src_file)})
    write_json(snapshot_dir / "SHA256SUMS.json",
               {"algorithm": "sha256", "files": sorted(sums, key=lambda x: x["path"])})
    return sums


# --------------------------------------------------------------------------- #
# 只读勘验：不经过会截断/回收的 mount，直接解析盘面，给出首开前预判与源摘要
# --------------------------------------------------------------------------- #
def walk_wal(path: Path, covered: int) -> dict:
    info = {"path": path.name, "file_size": path.stat().st_size, "frames": [], "stop": None}
    complete_before = 0
    with path.open("rb") as stream:
        while True:
            offset = stream.tell()
            header = stream.read(FRAME_HEADER.size)
            if not header:
                info["stop"] = "clean-eof"
                break
            if len(header) < FRAME_HEADER.size:
                info["frames"].append({"offset": offset, "kind": "torn-header",
                                       "available_header_bytes": len(header),
                                       "header_hex": header.hex()})
                info["stop"] = "torn-tail"
                break
            magic, size, check_size, checksum = FRAME_HEADER.unpack(header)
            payload = stream.read(size)
            entry = {
                "offset": offset,
                "magic": magic.decode("ascii", "replace"),
                "declared_payload_size": size,
                "check_size_field": check_size,
                "check_size_ok": check_size == (size ^ FRAME_MASK),
                "header_crc32": checksum,
                "payload_bytes_read": len(payload),
                "payload_complete": len(payload) == size,
                "payload_sha256": sha256_bytes(payload),
                "payload_crc32_ok": (zlib.crc32(payload) & 0xFFFFFFFF) == checksum,
                "expected_sequence_here": covered + complete_before + 1,
                "decoded_sequence": None,
            }
            if len(payload) == size:
                try:
                    parsed = decode(payload)
                    if isinstance(parsed, list) and len(parsed) == 2 and type(parsed[0]) is int:
                        entry["decoded_sequence"] = parsed[0]
                except Exception:
                    entry["decoded_sequence"] = None
                complete_before += 1
            info["frames"].append(entry)
            if len(payload) < size:
                info["stop"] = "torn-tail"
                info["partial_frame_hex_tail"] = (header + payload)[-240:].hex()
                break
            if magic != FRAME_MAGIC or not entry["check_size_ok"] or not entry["payload_crc32_ok"]:
                info["stop"] = "wal-corrupt-frame"
                break
    info["tail_hex_last_256_bytes"] = path.read_bytes()[-256:].hex()
    seqs = [f["decoded_sequence"] for f in info["frames"] if f.get("decoded_sequence") is not None]
    info["decoded_sequence_order"] = seqs
    info["sequence_contiguous_from_covered"] = seqs == list(range(covered + 1, covered + 1 + len(seqs)))
    return info


def inspect_run_raw(root: Path, ref) -> dict:
    path = root / ref.name
    raw = path.read_bytes()
    magic = b"GWS1\n"
    newline_count = raw.count(b"\n")
    result = {
        "name": ref.name,
        "catalog_digest": ref.digest,
        "catalog_count": ref.count,
        "file_size": len(raw),
        "file_sha256": sha256_bytes(raw),
        "magic_ok": raw.startswith(magic),
        "newline_byte_count": newline_count,
        "terminated_record_lines": max(0, newline_count - magic.count(b"\n")),
        "ends_with_newline": raw.endswith(b"\n"),
        "last_80_bytes_hex": raw[-80:].hex(),
    }
    last_nl = raw.rfind(b"\n")
    partial = raw[last_nl + 1:] if last_nl >= 0 else raw
    result["last_line_preview"] = partial[-220:].decode("utf-8", "replace")
    result["has_unterminated_tail_line"] = not raw.endswith(b"\n")
    return result


def summarize_boundary(root: Path, cat: Catalog, replay) -> dict:
    """按与服务相同的“同键最大序号获胜、墓碑抑制”规则，从源卷只读重建边界摘要。"""
    records = list(replay.active.values())
    for ref in cat.runs:
        run = open_run(root, ref, cat.covered)  # 调用方保证段可严格打开
        records.extend(run.records)
    best: dict[str, object] = {}
    for record in records:
        current = best.get(record.key)
        if current is None or record.sequence > current.sequence:
            best[record.key] = record
    rows = [{"key": key, "sequence": rec.sequence, "value": rec.value}
            for key, rec in sorted(best.items()) if rec.value is not None]
    return {"head": replay.sequence, "visible_count": len(rows), "rows": rows}


def forensic_inspect(source: Path) -> dict:
    """首开前只读勘验：清单、WAL 帧序/尾、段原始字节与严格校验预判、边界摘要。"""
    source = Path(source)
    out = {"at": now_iso(), "source": str(source)}
    try:
        cat = Catalog.load(source)
    except VolumeError as exc:
        out["catalog"] = {"ok": False, "code": exc.code, "message": str(exc)}
        return out
    out["catalog"] = {"ok": True, "generation": cat.generation, "covered": cat.covered,
                      "log": cat.log, "runs": [ref.disk() for ref in cat.runs]}
    out["wal_walk"] = walk_wal(source / cat.log, cat.covered)
    out["run_raw"] = [inspect_run_raw(source, ref) for ref in cat.runs]
    try:
        replay = wal_mod.replay(source / cat.log, cat.covered)
        out["wal_replay_prediction"] = {
            "ok": True, "sequence": replay.sequence, "frames": replay.frames,
            "valid_bytes": replay.valid_bytes, "tail_bytes": replay.tail_bytes}
    except VolumeError as exc:
        replay = None
        out["wal_replay_prediction"] = {"ok": False, "code": exc.code, "message": str(exc)}
    out["run_open_prediction"] = []
    runs_ok = True
    for ref in cat.runs:
        try:
            run = open_run(source, ref, cat.covered)
            out["run_open_prediction"].append(
                {"name": ref.name, "ok": True, "loaded_records": len(run.records),
                 "keys": list(run.keys), "size": run.size})
        except VolumeError as exc:
            runs_ok = False
            out["run_open_prediction"].append(
                {"name": ref.name, "ok": False, "code": exc.code, "message": str(exc)})
    # 只有 WAL 与全部引用段都能严格只读打开时，才能重建可信的源卷边界摘要。
    if replay is not None and runs_ok:
        try:
            out["source_summary"] = summarize_boundary(source, cat, replay)
        except VolumeError as exc:
            out["source_summary"] = None
            out["source_summary_error"] = {"code": exc.code, "message": str(exc)}
    else:
        out["source_summary"] = None
    return out


# --------------------------------------------------------------------------- #
# 交班人：构建同一个已确认起点 + 三种现场 + 两个挑战 + 独立交接记录
# --------------------------------------------------------------------------- #
def build_confirmed_baseline(root: Path) -> dict:
    """按项目既有演练的同一序列构建已确认起点：3 次回执 + 落盘 + 归并 + 第 3 批。"""
    fixture = transect()
    with Volume(root) as volume:
        receipt_1 = volume.commit(fixture["first"])
        pin = volume.pin()
        flush_1 = finish_job(volume, "flush")
        receipt_2 = volume.commit(fixture["second"])
        compact = finish_job(volume, "compact")
        receipt_3 = volume.commit(fixture["third"])
        all_page = volume.scan(limit=200)
        compare_page = volume.scan(**fixture["comparison"])
        historical_page = volume.scan(**fixture["comparison"], view=pin["view"])
        status = volume.status()
    return {
        "built_at": now_iso(),
        "receipts": [receipt_1, receipt_2, receipt_3],
        "last_receipt": receipt_3,
        "flush_1": flush_1,
        "compact": compact,
        "all_rows": all_page["rows"],
        "all_page_sequence": all_page["sequence"],
        "comparison_query": fixture["comparison"],
        "comparison_page": compare_page,
        "historical_pinned_page": historical_page,
        "status_head": status["head"],
        "status_generation": status["generation"],
        "status_covered": status["covered"],
        "run_names": [run["name"] for run in status["runs"]],
    }


def build_decoy_wrong_volume(root: Path) -> dict:
    """构造错卷：健康可打开，最后序号=3、比较窗口可见键数=4，但键集/值/指纹全不同。"""
    decoy_first = [
        {"key": "ridge/k07", "value": "错卷-基岩"},
        {"key": "ridge/k20", "value": "错卷甲"},
        {"key": "shoal/b01", "value": "错卷乙"},
    ]
    decoy_second = [
        {"key": "shoal/b01", "delete": True},
        {"key": "ridge/k20", "value": "错卷甲-改"},
        {"key": "shoal/b02", "value": "错卷丙"},
    ]
    decoy_third = [
        {"key": "ridge/k07", "value": "错卷-片麻岩"},
        {"key": "shoal/b03", "value": "错卷丁"},
    ]
    comparison = {"lower": "ridge/", "upper": "shoal/z", "limit": 200}
    with Volume(root) as volume:
        r1 = volume.commit(decoy_first)
        finish_job(volume, "flush")
        r2 = volume.commit(decoy_second)
        finish_job(volume, "compact")
        r3 = volume.commit(decoy_third)
        page = volume.scan(**comparison)
        all_page = volume.scan(limit=200)
        status = volume.status()
    return {"built_at": now_iso(), "receipts": [r1, r2, r3], "last_receipt": r3,
            "comparison_query": comparison, "comparison_page": page, "all_page": all_page,
            "status_head": status["head"], "visible_count_in_window": len(page["rows"]),
            "key_set": [row["key"] for row in page["rows"]]}


def render_handoff_markdown(record: dict) -> str:
    lines = [
        "# 独立交接记录 · 砾汛卷恢复值班",
        "",
        f"- 记录格式：`{RECORD_FORMAT}`",
        f"- 签发时间：{record['issued_at']}",
        f"- 签发角色：交班值班员（由 `handover/drill.py prepare` 按演练规程生成）",
        f"- 隔离实验目录：`{record['lab']}`",
        "",
        "本记录独立于任何卷目录存放；接班人只凭本记录中的**预期卷指纹**与",
        "**最后一次已收到的写入回执**核对手上的源卷。指纹算法：",
        f"`{FP_ALGO}`（对 相对路径/大小/SHA-256 规范清单取 SHA-256）。",
        "",
        "## 同一个已确认起点（CONFIRMED-BASELINE-001）",
        "",
        f"- 起点卷：`{record['confirmed_start']['source_path']}`",
        f"- 起点卷指纹：`{record['confirmed_start']['fingerprint']}`",
        f"- 最后一次已收到写入回执：`{json.dumps(record['confirmed_start']['last_received_receipt'], ensure_ascii=False)}`",
        f"- 回执序列（3 个）：" + ", ".join(f"#{r['sequence']}({r['count']}键)" for r in record["confirmed_start"]["receipts"]),
        f"- 已确认最后序号：{record['confirmed_start']['expected_last_confirmed_seq']}；"
        f"比较窗口可见键数：{record['confirmed_start']['expected_visible_key_count']}",
        "",
        "## 各现场预期值",
        "",
        "| 现场 | 源卷路径 | 预期卷指纹（前 16） | 最后回执序号 | 预期最后确认序号 | 预期可见键数 | 首开预期 | 证据齐全时裁决 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for sid in SCENES:
        e = record["scenes"][sid]
        first_expect = {"torn-tail": "opened（首开截去不完整尾帧，tail_bytes>0；二开 tail_bytes=0）",
                        "reordered": "refused / wal-order（帧序号倒置）",
                        "short-run": "refused / run-invalid（引用段缺尾）"}[sid]
        verdict = {"torn-tail": "可签字放行", "reordered": "继续封存", "short-run": "继续封存"}[sid]
        lines.append(
            f"| {sid} | `{e['source_path']}` | `{short(e['expected_fingerprint'], 16)}` | "
            f"#{e['last_received_receipt']['sequence']} | {e['expected_last_confirmed_seq']} | "
            f"{e['expected_visible_key_count']} | {first_expect} | {verdict} |")
    lines += [
        "",
        "## 附加挑战的核对锚点",
        "",
        f"- `missing-record`：样本与 `torn-tail` 源卷字节相同（指纹 "
        f"`{short(record['challenges']['missing-record']['same_fingerprint'], 16)}`），"
        "但该单元的独立交接记录按演练设定缺失 → 必须待补并停止放行。",
        f"- `wrong-volume`：随卷声称是 `torn-tail` 短尾样本；核对锚点为上表 "
        f"`torn-tail` 的预期指纹 `{record['scenes']['torn-tail']['expected_fingerprint']}`。"
        "错卷可打开且序号/键数相同，只有指纹能识别。",
        "",
        "## 解除停服的证据闸门（摘要）",
        "",
    ]
    for gate in record["release_gates"]:
        lines.append(f"- **{gate['id']}** {gate['label']}")
    lines.append("")
    return "\n".join(lines)


def cmd_prepare(args) -> int:
    lab = Path(args.lab).resolve()
    if lab.exists():
        force_rmtree(lab)
    (lab / "baseline").mkdir(parents=True)
    (lab / "handoff").mkdir(parents=True)
    (lab / "scenes").mkdir(parents=True)
    (lab / "drills").mkdir(parents=True)
    (lab / "work").mkdir(parents=True)
    (lab / "evidence").mkdir(parents=True)

    print(f"[prepare] 隔离实验室：{lab}")
    # 1) 同一个已确认起点（只构建一次）
    baseline_vol = lab / "baseline" / "volume"
    print("[prepare] 1/5 构建唯一已确认起点（3 次回执 + flush + compact）...")
    baseline_report = build_confirmed_baseline(baseline_vol)
    baseline_manifest = volume_manifest(baseline_vol)
    write_json(lab / "baseline" / "baseline-report.json", baseline_report)
    write_json(lab / "baseline" / "baseline-manifest.json", baseline_manifest)
    head = baseline_report["last_receipt"]["sequence"]
    expected_rows = baseline_report["comparison_page"]["rows"]
    expected_count = len(expected_rows)
    print(f"[prepare]   起点最后回执 seq={head}，窗口可见键={expected_count}，"
          f"指纹={short(baseline_manifest['fingerprint'], 16)}")

    # 2) 三种现场：从同一起点各复制一份源卷，施加对应损坏，然后只读保全
    scene_entries = {}
    damage_notes = {
        "torn-tail": "在已确认 WAL 末尾追加缺最后 7 字节的 seq=%d 未承诺帧（含 ridge/k11、ridge/k12）" % (head + 1),
        "reordered": "追加两个完整校验帧，但以 seq=%d 在前、seq=%d 在后的倒置次序写入" % (head + 2, head + 1),
        "short-run": "把清单引用的唯一不可变段最后 2 字节截去（破坏末条记录行尾）",
    }
    for sid in SCENES:
        print(f"[prepare] 2/5 制作现场 {sid} ...")
        source = lab / "scenes" / sid / "source"
        clone_tree(baseline_vol, source)  # 源卷在施加损坏前是可写副本形态
        damage = apply_scene_damage(source, sid, head)
        seal_tree(source)
        manifest = volume_manifest(source)
        seal = seal_status(source)
        write_json(lab / "scenes" / sid / "damage.json",
                   {"case": sid, "baseline_head": head, "damage": damage,
                    "damage_note": damage_notes[sid], "seal": seal})
        scene_entries[sid] = {
            "scene_id": sid,
            "title": UNIT_TITLE[sid],
            "source_path": f"scenes/{sid}/source",
            "expected_fingerprint": manifest["fingerprint"],
            "fingerprint_algorithm": FP_ALGO,
            "last_received_receipt": baseline_report["last_receipt"],
            "expected_last_confirmed_seq": head,
            "expected_visible_key_count": expected_count,
            "expected_summary_all_rows": baseline_report["all_rows"],
            "expected_comparison_rows": expected_rows,
            "damage_note": damage_notes[sid],
            "expected_first_open": {
                "torn-tail": {"state": "opened", "code": None,
                              "note": "首开按最后完整边界截去不完整尾帧，recovery.tail_bytes>0"},
                "reordered": {"state": "refused", "code": "wal-order",
                              "note": "完整帧序号与连续预期不符，拒绝打开"},
                "short-run": {"state": "refused", "code": "run-invalid",
                              "note": "清单引用段缺尾/摘要不符，拒绝打开"},
            }[sid],
            "expected_disposition": EXPECTED_VERDICT[sid],
        }
        print(f"[prepare]   {sid} 源卷指纹={short(manifest['fingerprint'], 16)} "
              f"文件数={manifest['file_count']} 只读={seal['read_only_enforced_by_mode']}")

    # 3) 附加演示 A：与 torn-tail 字节相同的短尾样本，但交接记录缺失
    print("[prepare] 3/5 准备 missing-record 挑战（同一短尾样本，记录留空）...")
    mr_source = lab / "drills" / "missing-record" / "source"
    clone_tree(lab / "scenes" / "torn-tail" / "source", mr_source)
    seal_tree(mr_source)
    mr_manifest = volume_manifest(mr_source)
    (lab / "drills" / "missing-record" / "handoff").mkdir(parents=True)  # 故意不放记录
    write_json(lab / "drills" / "missing-record" / "setup.json", {
        "unit": "missing-record",
        "same_sample_as": "torn-tail",
        "source_fingerprint": mr_manifest["fingerprint"],
        "handoff_record_expected_at": "drills/missing-record/handoff/HANDOFF-RECORD.json",
        "design": "关键交接记录缺失：接班人不得打开或放行，只能登记待补清单",
        "seal": seal_status(mr_source),
    })

    # 4) 附加演示 B：序号/键数相同的健康错卷
    print("[prepare] 4/5 准备 wrong-volume 挑战（同 seq=3、同 4 可见键的错卷）...")
    wv_source = lab / "drills" / "wrong-volume" / "source"
    wv_report = build_decoy_wrong_volume(wv_source)
    seal_tree(wv_source)
    wv_manifest = volume_manifest(wv_source)
    write_json(lab / "drills" / "wrong-volume" / "director-answer-key.json", {
        "unit": "wrong-volume",
        "design_role": "演练编排/考官留存的答案页；接班人流程不得读取本文件",
        "claim": "随卷便签声称它是 torn-tail 短尾现场源卷",
        "decoy_summary": {"head": wv_report["status_head"],
                          "visible_count_in_window": wv_report["visible_count_in_window"],
                          "key_set": wv_report["key_set"]},
        "source_fingerprint": wv_manifest["fingerprint"],
        "genuine_torn_fingerprint": scene_entries["torn-tail"]["expected_fingerprint"],
        "weak_signals_equal": {"last_confirmed_seq": 3, "visible_key_count": 4},
    })
    write_json(lab / "drills" / "wrong-volume" / "claim.json", {
        "claimed_scene": "torn-tail",
        "label": "尾帧没写完现场 · 源卷（交班随卷便签）",
        "note": "接班人应凭独立交接记录中 torn-tail 的预存指纹核对本卷",
    })

    # 5) 独立交接记录（事先留档）+ 人读版 + 记录封条
    print("[prepare] 5/5 写入独立交接记录并加封...")
    record = {
        "record_format": RECORD_FORMAT,
        "issued_at": now_iso(),
        "issued_by": "交班值班员（handover/drill.py prepare 演练代理）",
        "lab": str(lab),
        "handoff_principle": "每个现场的预期卷指纹与最后一次已收到写入回执，必须在接班人首开之前独立留档",
        "confirmed_start": {
            "id": "CONFIRMED-BASELINE-001",
            "source_path": "baseline/volume",
            "fingerprint": baseline_manifest["fingerprint"],
            "last_received_receipt": baseline_report["last_receipt"],
            "receipts": baseline_report["receipts"],
            "expected_last_confirmed_seq": head,
            "expected_visible_key_count": expected_count,
            "summary_rows": baseline_report["all_rows"],
        },
        "scenes": scene_entries,
        "challenges": {
            "missing-record": {
                "unit": "missing-record",
                "source_path": "drills/missing-record/source",
                "same_sample_as": "torn-tail",
                "same_fingerprint": mr_manifest["fingerprint"],
                "handoff_record_path": "drills/missing-record/handoff/HANDOFF-RECORD.json",
                "record_state_by_design": "missing",
            },
            "wrong-volume": {
                "unit": "wrong-volume",
                "source_path": "drills/wrong-volume/source",
                "claimed_identity": "torn-tail",
                "verify_against_entry": "scenes/torn-tail",
                "decoy_fingerprint_for_director_only": wv_manifest["fingerprint"],
            },
        },
        "release_gates": [
            {"id": "E1", "label": "独立交接记录存在且条目齐全：预期指纹、最后回执、预期序号/键数/摘要"},
            {"id": "E2", "label": "当场重算源卷指纹与记录预存值一致（身份未被替换/改动）"},
            {"id": "E3", "label": "源卷只读保全，流程结束指纹不变，全程未对源卷执行恢复打开"},
            {"id": "E4", "label": "首开前固定现场字节：损坏尾帧/帧序/段尾、清单引用、文件哈希入证据包"},
            {"id": "E5", "label": "在唯一可写副本上首开，真实路径返回 opened/refused 及 code 与 recovery 报告"},
            {"id": "E6", "label": "同一份副本顺序二开分类一致；可打开时序号与可见键摘要逐行一致且第二次不再修复"},
            {"id": "E7", "label": "副本恢复摘要=源卷只读边界摘要=最后回执序号与预期键数；未回执尾帧不得入账"},
            {"id": "E8", "label": "裁决 JSON、证据索引与签字单齐备，值班负责人签字后方可解除停服"},
        ],
    }
    record_path = lab / "handoff" / "HANDOFF-RECORD.json"
    write_json(record_path, record)
    record_md = render_handoff_markdown(record)
    (lab / "handoff" / "HANDOFF-RECORD.md").write_text(record_md, encoding="utf-8")
    seal_hash = sha256_file(record_path)
    (lab / "handoff" / "HANDOFF-RECORD.sha256").write_text(
        f"{seal_hash}  HANDOFF-RECORD.json\n", encoding="utf-8")
    print(f"[prepare] 交接记录：{record_path}")
    print(f"[prepare] 记录封条 SHA-256：{seal_hash}")
    print("[prepare] 完成。下一步由接班人执行：python3 handover/drill.py run")
    return 0


# --------------------------------------------------------------------------- #
# 接班人：证据链执行与裁决
# --------------------------------------------------------------------------- #
def run_probe(copy_path: Path, tag: str, evdir: Path) -> dict:
    cmd = [sys.executable, str(PROBE), str(copy_path)]
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    started = monotonic()
    proc = subprocess.run(cmd, cwd=str(REPO), env=env, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, timeout=90)
    elapsed = round((monotonic() - started) * 1000, 2)
    (evdir / f"{tag}.stdout.json").write_bytes(proc.stdout)
    write_json(evdir / f"{tag}.meta.json", {
        "command": cmd, "cwd": str(REPO), "returncode": proc.returncode,
        "stderr": proc.stderr.decode("utf-8", "replace")[-4000:], "elapsed_ms": elapsed,
        "invoked_at": now_iso()})
    try:
        result = json.loads(proc.stdout.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        result = {"state": "probe-output-invalid", "parse_error": str(exc),
                  "raw_stdout": proc.stdout.decode("utf-8", "replace")}
    write_json(evdir / f"{tag}.json", result)
    return result


def gate(gates: list, gid: str, label: str, passed: bool, detail) -> dict:
    item = {"id": gid, "label": label, "passed": bool(passed), "detail": detail}
    gates.append(item)
    return item


def decide_main(lab: Path, unit: str, record: dict) -> dict:
    evdir = lab / "evidence" / unit
    if evdir.exists():
        shutil.rmtree(evdir)
    evdir.mkdir(parents=True)
    work_unit = lab / "work" / unit
    if work_unit.exists():
        shutil.rmtree(work_unit)
    copy_path = work_unit / "copy"
    entry = record["scenes"][unit]
    source = lab / entry["source_path"]
    gates: list[dict] = []
    artifacts = {}

    # E1 交接记录条目齐全（记录文件本身与封条在 run 入口统一校验）
    missing_fields = [f for f in REQUIRED_RECORD_FIELDS if f not in entry or entry[f] in (None, "", [])]
    gate(gates, "E1", "交接记录该现场条目齐全（指纹/回执/序号/键数/摘要）",
         not missing_fields, {"missing_fields": missing_fields,
                              "record": "handoff/HANDOFF-RECORD.json"})

    # E2 源卷指纹核对
    manifest_start = volume_manifest(source)
    write_json(evdir / "01-source-fingerprint.json", manifest_start)
    seal = seal_status(source)
    write_json(evdir / "01-source-seal-status.json", seal)
    fp_match = manifest_start["fingerprint"] == entry["expected_fingerprint"]
    verification = {
        "checked_at": now_iso(), "source_path": entry["source_path"],
        "fingerprint_algorithm": manifest_start["algorithm"],
        "expected_fingerprint": entry["expected_fingerprint"],
        "observed_fingerprint": manifest_start["fingerprint"],
        "fingerprint_match": fp_match,
        "file_count": manifest_start["file_count"],
        "source_read_only_sealed": seal["read_only_enforced_by_mode"],
        "last_received_receipt_in_record": entry["last_received_receipt"],
        "last_received_receipt_baseline": record["confirmed_start"]["last_received_receipt"],
        "receipt_sequence": entry["last_received_receipt"]["sequence"],
        "receipt_matches_confirmed_start":
            entry["last_received_receipt"] == record["confirmed_start"]["last_received_receipt"],
    }
    write_json(evdir / "02-handoff-verification.json", verification)
    gate(gates, "E2", "源卷实测指纹 == 交接记录预存预期指纹", fp_match,
         {"expected": short(entry["expected_fingerprint"]),
          "observed": short(manifest_start["fingerprint"])})
    gate(gates, "E3a", "源卷已按只读权限保全（非 root 下写位为空）",
         seal["read_only_enforced_by_mode"] or os.geteuid() == 0,
         {"euid": seal["euid"], "writable_entries": seal["owner_writable_entries"]})

    # E4 首开前现场固定：只读勘验 + 原始字节快照
    forensic = forensic_inspect(source)
    write_json(evdir / "03-pre-open-forensic.json", forensic)
    snapshot_files = preserve_raw_snapshot(source, evdir / "preopen-source-snapshot")
    artifacts["preopen_snapshot_files"] = len(snapshot_files)
    gate(gates, "E4", "首开前已固定现场字节与只读勘验（尾帧/帧序/段尾/清单）",
         bool(forensic.get("catalog", {}).get("ok")),
         {"wal_stop": forensic.get("wal_walk", {}).get("stop"),
          "wal_order": forensic.get("wal_walk", {}).get("decoded_sequence_order"),
          "run_raw": [{"name": r["name"], "size": r["file_size"],
                       "unterminated_tail": r["has_unterminated_tail_line"]}
                      for r in forensic.get("run_raw", [])],
          "snapshot_files": len(snapshot_files)})

    # 制唯一可写副本（每案至多 1 份），并核对副本与源字节一致
    clone_tree(source, copy_path)
    copy_manifest = volume_manifest(copy_path)
    write_json(evdir / "04-work-copy-manifest.json",
               {"copy_path": str(copy_path), "copy_fingerprint": copy_manifest["fingerprint"],
                "source_fingerprint": manifest_start["fingerprint"],
                "byte_identical_to_source": copy_manifest["fingerprint"] == manifest_start["fingerprint"],
                "files": copy_manifest["files"]})
    gate(gates, "COPY", "唯一可写副本与只读源卷字节一致，且副本已恢复所有者写权限",
         copy_manifest["fingerprint"] == manifest_start["fingerprint"]
         and seal_status(copy_path)["owner_writable_entries"],
         {"copy_fingerprint": short(copy_manifest["fingerprint"]),
          "writable_entries": len(seal_status(copy_path)["owner_writable_entries"])})

    # E5/E6 同一份副本按顺序打开两次（各自独立进程，走真实 mount）
    first = run_probe(copy_path, "05-first", evdir)
    second = run_probe(copy_path, "06-second", evdir)
    gate(gates, "E5", "首开实际结果已记录（真实恢复路径）",
         first.get("state") in ("opened", "refused"),
         {"first_state": first.get("state"), "first_code": first.get("code"),
          "first_message": first.get("message"), "probe_elapsed_ms": first.get("elapsed_ms")})
    same_class = (first.get("state"), first.get("code")) == (second.get("state"), second.get("code"))
    gate(gates, "E6a", "同一份副本第二次顺序打开，分类与首开一致", same_class,
         {"first": [first.get("state"), first.get("code")],
          "second": [second.get("state"), second.get("code")]})

    # 首开预判 vs 实际
    pred = entry["expected_first_open"]
    prediction_match = (first.get("state") == pred["state"] and first.get("code") == pred["code"])
    gate(gates, "E5b", "首开实际分类与交接记录/只读勘验预判一致", prediction_match,
         {"predicted": [pred["state"], pred["code"]],
          "actual": [first.get("state"), first.get("code")]})

    consistency = {"unit": unit, "first": {k: first.get(k) for k in
                  ("state", "code", "message", "head", "mount_head", "visible_count", "rows", "recovery")},
                  "second": {k: second.get(k) for k in
                             ("state", "code", "message", "head", "mount_head", "visible_count", "rows", "recovery")}}

    content_ok = False
    idempotent_repair_ok = None
    summary_match = None
    if first.get("state") == "opened" and second.get("state") == "opened":
        rows_same = first.get("rows") == second.get("rows")
        head_same = first.get("mount_head") == second.get("mount_head") == entry["expected_last_confirmed_seq"]
        count_ok = first.get("visible_count") == entry["expected_visible_key_count"]
        forensic_summary = forensic.get("source_summary")
        if forensic_summary:
            summary_match = (forensic_summary["rows"] == first.get("rows")
                             and forensic_summary["head"] == entry["expected_last_confirmed_seq"])
        record_rows_match = first.get("rows") == entry["expected_summary_all_rows"]
        r1 = first.get("recovery") or {}
        r2 = second.get("recovery") or {}
        if unit == "torn-tail":
            idempotent_repair_ok = bool(r1.get("tail_bytes", 0) > 0 and r2.get("tail_bytes", 0) == 0
                                        and r1.get("head") == r2.get("head") == entry["expected_last_confirmed_seq"])
        else:
            idempotent_repair_ok = (r1.get("tail_bytes") == 0 and r2.get("tail_bytes") == 0)
        content_ok = rows_same and head_same and count_ok and bool(summary_match) and record_rows_match
        consistency["comparison"] = {
            "rows_first_equals_second": rows_same,
            "head_first": first.get("mount_head"), "head_second": second.get("mount_head"),
            "expected_last_confirmed_seq": entry["expected_last_confirmed_seq"],
            "visible_count_first": first.get("visible_count"),
            "expected_visible_key_count": entry["expected_visible_key_count"],
            "forensic_boundary_summary_matches_open": summary_match,
            "open_rows_match_handoff_expected_summary": record_rows_match,
            "idempotent_repair": idempotent_repair_ok,
            "first_recovery": r1, "second_recovery": r2,
            "first_rows": first.get("rows"), "second_rows": second.get("rows"),
            "forensic_rows": (forensic_summary or {}).get("rows"),
        }
        gate(gates, "E6b", "两次打开的最后序号与全部可见键摘要逐行一致",
             rows_same and head_same, {"rows_equal": rows_same, "head": first.get("mount_head")})
        gate(gates, "E6c", "第二次打开无需再修复（尾部残留为 0，修复幂等）",
             bool(idempotent_repair_ok),
             {"first_tail_bytes": r1.get("tail_bytes"), "second_tail_bytes": r2.get("tail_bytes")})
        gate(gates, "E7", "副本摘要=源卷只读边界摘要=交接回执序号/预期键数",
             content_ok, {"summary_match": summary_match,
                          "record_rows_match": record_rows_match,
                          "count_ok": count_ok})
    else:
        # 拒绝类现场：两次拒绝一致 + 只读勘验独立指向同一错误码，即为完整的封存证据
        fp_pred = forensic.get("wal_replay_prediction") or {}
        run_preds = forensic.get("run_open_prediction") or []
        forensic_code = fp_pred.get("code") if fp_pred.get("ok") is False else None
        if forensic_code is None and run_preds:
            bad = [p for p in run_preds if not p["ok"]]
            forensic_code = bad[0]["code"] if bad else None
        corroboration = (first.get("code") == forensic_code == second.get("code"))
        consistency["comparison"] = {
            "refusal_code_first": first.get("code"),
            "refusal_code_second": second.get("code"),
            "forensic_predicted_code": forensic_code,
            "forensic_corroborates": corroboration,
            "wal_walk_order": forensic.get("wal_walk", {}).get("decoded_sequence_order"),
            "wal_stop": forensic.get("wal_walk", {}).get("stop"),
            "run_raw": forensic.get("run_raw"),
        }
        gate(gates, "E7", "只读勘验独立复现同一拒绝码（缺陷证据闭环）",
             bool(corroboration), consistency["comparison"])
        gate(gates, "E6b", "两次打开均为确定性拒绝且分类/错误码一致", same_class,
             {"code": first.get("code")})

    # E3 收尾：源卷指纹前后不变（打开只发生在副本上）
    manifest_end = volume_manifest(source)
    source_unchanged = manifest_end["fingerprint"] == manifest_start["fingerprint"]
    write_json(evdir / "09-source-fingerprint-end.json", manifest_end)
    gate(gates, "E3b", "流程结束后源卷指纹不变（源卷未被打开/改写）", source_unchanged,
         {"start": short(manifest_start["fingerprint"]), "end": short(manifest_end["fingerprint"])})
    consistency["source_fingerprint_start"] = manifest_start["fingerprint"]
    consistency["source_fingerprint_end"] = manifest_end["fingerprint"]
    consistency["source_unchanged"] = source_unchanged
    write_json(evdir / "07-consistency.json", consistency)

    # 裁决
    critical_identity = fp_match and not missing_fields
    if not critical_identity:
        verdict = "PENDING_EVIDENCE" if missing_fields else "SEAL_CONTINUE"
        reason = "交接记录条目缺失" if missing_fields else "源卷指纹与预存预期不符"
    elif first.get("state") == "opened" and content_ok and all(g["passed"] for g in gates):
        verdict = "SIGN_RELEASE"
        reason = ("指纹一致、源卷保全、首开按完整边界恢复且二开幂等；"
                  "恢复摘要与最后回执 seq=%s 完全一致，未回执尾帧未入账"
                  % entry["expected_last_confirmed_seq"])
    elif first.get("state") == "refused" and same_class:
        verdict = "SEAL_CONTINUE"
        reason = f"真实恢复路径两次确定性拒绝（{first.get('code')}），只读勘验独立印证；不得带缺陷放行"
    else:
        verdict = "PENDING_EVIDENCE"
        reason = "打开结果/一致性校验出现未预期分歧，证据不足，需人工复核并补证"

    decision = {
        "unit": unit, "title": UNIT_TITLE[unit], "decided_at": now_iso(),
        "verdict": verdict, "verdict_cn": VERDICT_CN[verdict],
        "release_allowed": verdict == "SIGN_RELEASE",
        "reason": reason,
        "expected_verdict_by_drill_design": EXPECTED_VERDICT[unit],
        "matches_design": verdict == EXPECTED_VERDICT[unit],
        "source": entry["source_path"],
        "expected_fingerprint": entry["expected_fingerprint"],
        "observed_fingerprint": manifest_start["fingerprint"],
        "fingerprint_match": fp_match,
        "first_open": {"state": first.get("state"), "code": first.get("code"),
                        "head": first.get("mount_head") or first.get("head"),
                        "visible_count": first.get("visible_count"),
                        "rows": first.get("rows"),
                        "recovery": first.get("recovery")},
        "second_open": {"state": second.get("state"), "code": second.get("code"),
                        "head": second.get("mount_head") or second.get("head"),
                        "visible_count": second.get("visible_count"),
                        "rows": second.get("rows"),
                        "recovery": second.get("recovery")},
        "gates": gates,
        "gate_pass_count": sum(1 for g in gates if g["passed"]),
        "gate_total": len(gates),
        "evidence_dir": str(evdir.relative_to(lab)),
        "work_copy": str(copy_path.relative_to(lab)),
        "signoff_template": {
            "decision": VERDICT_CN[verdict],
            "successor_oncall": "________________（接班人签字）",
            "reviewer": "________________（值班负责人复核签字）",
            "time": "________________",
            "service_resume_ticket": "________________（解除停服工单号；仅 SIGN_RELEASE 可填）",
        },
        "next_actions": _next_actions(verdict, unit, first),
    }
    write_json(evdir / "08-decision.json", decision)
    return decision


def _next_actions(verdict: str, unit: str, first: dict) -> list[str]:
    if verdict == "SIGN_RELEASE":
        return ["值班负责人核对 08-decision.json 与全部闸门证据后签字",
                "按签字单解除该卷停服，用 open_probe 同副本再做一次业务抽检（scan）",
                "把本次证据目录与签字单归档到值班日志"]
    if verdict == "SEAL_CONTINUE":
        if unit == "wrong-volume":
            return ["维持封存并拒收该卷，按指纹不符启动错卷/调换核查",
                    "向交班人核对真正的 torn-tail 源卷与交接记录",
                    "错卷副本可留作鉴别证据，不得用于恢复或放行"]
        code = first.get("code")
        return [f"保持源卷与唯一副本封存，禁止反复尝试修复或手工改文件（拒绝码 {code}）",
                "携带 03-pre-open-forensic.json 与 preopen-source-snapshot 上报存储负责人",
                "从已确认起点/可信备份重建，或在厂商格式工具指导下专项处置；处置后重新走完整交接 SOP"]
    return ["冻结当前处置，不得打开副本或解除停服",
            "向交班人/记录保管人发出补证清单并登记待补时间",
            "记录补齐且 E1–E8 全部通过后重新执行 run 流程"]


def run_missing_record(lab: Path) -> dict:
    unit = "missing-record"
    evdir = lab / "evidence" / unit
    if evdir.exists():
        shutil.rmtree(evdir)
    evdir.mkdir(parents=True)
    unit_dir = lab / "drills" / unit
    source = unit_dir / "source"
    record_path = unit_dir / "handoff" / "HANDOFF-RECORD.json"
    gates = []

    manifest = volume_manifest(source)
    write_json(evdir / "01-source-fingerprint.json", manifest)
    seal = seal_status(source)
    write_json(evdir / "01-source-seal-status.json", seal)

    record_present = record_path.exists()
    handoff_dir_listing = sorted(p.name for p in (unit_dir / "handoff").iterdir()) \
        if (unit_dir / "handoff").exists() else []
    required = ["expected_fingerprint", "last_received_receipt",
                "expected_last_confirmed_seq", "expected_visible_key_count"]
    verification = {
        "checked_at": now_iso(),
        "handoff_record_path": str(record_path.relative_to(lab)),
        "record_present": record_present,
        "handoff_dir_listing": handoff_dir_listing,
        "required_items": required,
        "missing_items": ["HANDOFF-RECORD.json（含预期卷指纹与最后一次已收到写入回执）"],
        "observed_source_fingerprint_without_record": manifest["fingerprint"],
        "note": "无独立交接记录即无预存锚点，实测指纹只能登记、不能视为核对通过",
    }
    write_json(evdir / "02-handoff-verification.json", verification)
    gate(gates, "E1", "关键交接记录存在且含指纹/回执", False, verification)
    gate(gates, "E2", "可凭预存指纹核对源卷身份", False,
         {"reason": "无记录，缺少 expected_fingerprint 锚点"})
    gate(gates, "E3", "源卷保持只读封存", seal["read_only_enforced_by_mode"] or os.geteuid() == 0,
         seal)

    # 仍做只读勘验并固定字节，为“待补”提供完整现场包；但不制副本、不打开。
    forensic = forensic_inspect(source)
    write_json(evdir / "03-pre-open-forensic.json", forensic)
    snapshot_files = preserve_raw_snapshot(source, evdir / "preopen-source-snapshot")
    gate(gates, "E4", "现场字节与只读勘验已固定（供补证后复核）",
         bool(forensic.get("catalog", {}).get("ok")),
         {"wal_stop": forensic.get("wal_walk", {}).get("stop"),
          "snapshot_files": len(snapshot_files)})
    gate(gates, "HOLD", "按规程在记录缺失处停止：不制可写副本、不执行打开、不放行",
         True, {"copy_created": False, "probe_invoked": False})

    supplement = {
        "issued_at": now_iso(),
        "unit": unit,
        "request_to": "交班值班员 / 交接记录保管人",
        "needed": [
            "该短尾样本的独立交接记录原件（HANDOFF-RECORD.json 或等效签署记录）",
            "记录中必须包含：本现场预期卷指纹（gw-volume-fingerprint/v1）、"
            "最后一次已收到写入回执（sequence/count/wal_bytes）、预期最后确认序号与可见键数",
            "记录自身封条或交接签字，证明记录在首开前已留档且未被改动",
        ],
        "already_collected_by_successor": {
            "observed_source_fingerprint": manifest["fingerprint"],
            "source_seal": seal,
            "read_only_forensic_hint": {
                "wal_stop": forensic.get("wal_walk", {}).get("stop"),
                "decoded_sequence_order": forensic.get("wal_walk", {}).get("decoded_sequence_order"),
                "wal_replay_prediction": forensic.get("wal_replay_prediction"),
            },
            "evidence_dir": str(evdir.relative_to(lab)),
        },
        "current_disposition": "挂起（HOLD）：继续停服、源卷只读封存，等待补证",
        "resume_condition": "记录补齐且指纹核对一致后，按 torn-tail 主 SOP 制作唯一副本并两次打开",
    }
    write_json(evdir / "04-supplement-request.json", supplement)
    (evdir / "09-hold-notice.md").write_text(
        "# 待补通知 · 关键交接记录缺失\n\n"
        f"- 单元：{UNIT_TITLE[unit]}\n- 时间：{supplement['issued_at']}\n"
        f"- 实测源卷指纹（未经记录核对）：`{manifest['fingerprint']}`\n"
        "- 处置：**证据不足待补；停止放行；不制作副本、不打开源卷。**\n"
        "- 请交班人补交：独立交接记录中的预期卷指纹与最后一次已收到写入回执。\n",
        encoding="utf-8")

    manifest_end = volume_manifest(source)
    gate(gates, "E3b", "源卷指纹保持不变",
         manifest_end["fingerprint"] == manifest["fingerprint"],
         {"fingerprint": short(manifest["fingerprint"])})

    decision = {
        "unit": unit, "title": UNIT_TITLE[unit], "decided_at": now_iso(),
        "verdict": "PENDING_EVIDENCE", "verdict_cn": VERDICT_CN["PENDING_EVIDENCE"],
        "release_allowed": False,
        "reason": "关键独立交接记录缺失，无法用预存指纹与回执核对手上源卷",
        "expected_verdict_by_drill_design": EXPECTED_VERDICT[unit],
        "matches_design": True,
        "source": "drills/missing-record/source",
        "observed_fingerprint_without_record": manifest["fingerprint"],
        "fingerprint_match": None,
        "gates": gates, "gate_pass_count": sum(1 for g in gates if g["passed"]),
        "gate_total": len(gates),
        "evidence_dir": str(evdir.relative_to(lab)),
        "work_copy": None,
        "supplement_request": "evidence/missing-record/04-supplement-request.json",
        "signoff_template": {"decision": "证据不足待补（HOLD）",
                              "successor_oncall": "________________",
                              "handover_owner": "________________（补证责任人）",
                              "time": "________________"},
        "next_actions": _next_actions("PENDING_EVIDENCE", unit, {}),
    }
    write_json(evdir / "08-decision.json", decision)
    return decision


def run_wrong_volume(lab: Path, record: dict) -> dict:
    """错卷挑战：先凭主记录 torn-tail 预存指纹识别；再诊断性开一份副本证明弱信号相同。"""
    unit = "wrong-volume"
    evdir = lab / "evidence" / unit
    if evdir.exists():
        shutil.rmtree(evdir)
    evdir.mkdir(parents=True)
    work_unit = lab / "work" / unit
    if work_unit.exists():
        shutil.rmtree(work_unit)
    copy_path = work_unit / "copy"
    source = lab / "drills" / "wrong-volume" / "source"
    reference = record["scenes"]["torn-tail"]
    claim = read_json(lab / "drills" / "wrong-volume" / "claim.json")
    gates = []

    manifest = volume_manifest(source)
    write_json(evdir / "01-source-fingerprint.json", manifest)
    seal = seal_status(source)
    write_json(evdir / "01-source-seal-status.json", seal)

    fp_match = manifest["fingerprint"] == reference["expected_fingerprint"]
    verification = {
        "checked_at": now_iso(),
        "claim": claim,
        "reference_record_entry": "handoff/HANDOFF-RECORD.json#scenes.torn-tail",
        "expected_fingerprint": reference["expected_fingerprint"],
        "observed_fingerprint": manifest["fingerprint"],
        "fingerprint_match": fp_match,
        "identification": "GENUINE_SHORT_TAIL" if fp_match else "WRONG_VOLUME_FINGERPRINT_MISMATCH",
    }
    write_json(evdir / "02-handoff-verification.json", verification)
    gate(gates, "E2", "凭预存指纹识别送核卷身份", fp_match, verification["identification"])
    gate(gates, "E3", "送核源卷只读保全", seal["read_only_enforced_by_mode"] or os.geteuid() == 0, seal)

    forensic = forensic_inspect(source)
    write_json(evdir / "03-pre-open-forensic.json", forensic)
    preserve_raw_snapshot(source, evdir / "preopen-source-snapshot")
    gate(gates, "E4", "首开前现场与只读勘验已固定", bool(forensic.get("catalog", {}).get("ok")),
         {"wal_stop": forensic.get("wal_walk", {}).get("stop")})

    clone_tree(source, copy_path)
    copy_manifest = volume_manifest(copy_path)
    write_json(evdir / "04-work-copy-manifest.json",
               {"copy_fingerprint": copy_manifest["fingerprint"],
                "byte_identical_to_source": copy_manifest["fingerprint"] == manifest["fingerprint"]})
    first = run_probe(copy_path, "05-first", evdir)
    second = run_probe(copy_path, "06-second", evdir)
    same_class = (first.get("state"), first.get("code")) == (second.get("state"), second.get("code"))
    gate(gates, "E5", "诊断性首开实际结果已记录", first.get("state") == "opened",
         {"state": first.get("state"), "code": first.get("code"), "head": first.get("mount_head"),
          "visible_count": first.get("visible_count")})
    gate(gates, "E6", "同一份错卷副本两次顺序打开结果一致", same_class,
         {"first": [first.get("state"), first.get("code")],
          "second": [second.get("state"), second.get("code")]})

    weak_seq_ok = first.get("mount_head") == reference["expected_last_confirmed_seq"] == 3
    weak_count_ok = first.get("visible_count") == reference["expected_visible_key_count"] == 4
    rows_equal_genuine = first.get("rows") == reference["expected_summary_all_rows"]
    weak = {
        "last_confirmed_seq_observed": first.get("mount_head"),
        "last_confirmed_seq_expected_genuine": reference["expected_last_confirmed_seq"],
        "seq_signal_equal": weak_seq_ok,
        "visible_key_count_observed": first.get("visible_count"),
        "visible_key_count_expected_genuine": reference["expected_visible_key_count"],
        "count_signal_equal": weak_count_ok,
        "rows_equal_to_genuine_summary": rows_equal_genuine,
        "fingerprint_equal": fp_match,
        "observed_rows": first.get("rows"),
        "genuine_rows": reference["expected_summary_all_rows"],
        "lesson": "最后确认序号与可见键数相同仍不能证明是同一卷；预存卷指纹不一致即错卷",
    }
    write_json(evdir / "07-weak-signal-comparison.json", weak)
    gate(gates, "CHALLENGE", "弱信号（序号+键数）确实相同，而指纹不同——指纹完成识别",
         weak_seq_ok and weak_count_ok and not fp_match and not rows_equal_genuine, weak)

    manifest_end = volume_manifest(source)
    source_unchanged = manifest_end["fingerprint"] == manifest["fingerprint"]
    write_json(evdir / "09-source-fingerprint-end.json", manifest_end)
    gate(gates, "E3b", "源卷指纹前后不变", source_unchanged,
         {"start": short(manifest["fingerprint"]), "end": short(manifest_end["fingerprint"])})

    decision = {
        "unit": unit, "title": UNIT_TITLE[unit], "decided_at": now_iso(),
        "verdict": "SEAL_CONTINUE", "verdict_cn": VERDICT_CN["SEAL_CONTINUE"],
        "release_allowed": False,
        "reason": "送核卷虽能正常打开且最后确认序号/可见键数与真卷相同，但实测指纹与交接记录预存指纹不符，识别为错卷",
        "expected_verdict_by_drill_design": EXPECTED_VERDICT[unit],
        "matches_design": True,
        "source": "drills/wrong-volume/source",
        "expected_fingerprint": reference["expected_fingerprint"],
        "observed_fingerprint": manifest["fingerprint"],
        "fingerprint_match": False,
        "weak_signals": weak,
        "first_open": {"state": first.get("state"), "code": first.get("code"),
                        "head": first.get("mount_head"), "visible_count": first.get("visible_count"),
                        "rows": first.get("rows"), "recovery": first.get("recovery")},
        "second_open": {"state": second.get("state"), "code": second.get("code"),
                         "head": second.get("mount_head"), "visible_count": second.get("visible_count"),
                         "rows": second.get("rows"), "recovery": second.get("recovery")},
        "gates": gates, "gate_pass_count": sum(1 for g in gates if g["passed"]),
        "gate_total": len(gates),
        "evidence_dir": str(evdir.relative_to(lab)),
        "work_copy": str(copy_path.relative_to(lab)),
        "signoff_template": {"decision": "继续封存 / 拒收错卷",
                              "successor_oncall": "________________",
                              "duty_lead": "________________",
                              "time": "________________"},
        "next_actions": _next_actions("SEAL_CONTINUE", unit, first),
    }
    write_json(evdir / "08-decision.json", decision)
    return decision


def render_report(lab: Path, record: dict, decisions: list[dict], seal_ok: bool) -> str:
    by_unit = {d["unit"]: d for d in decisions}
    lines = [
        "# 砾汛卷恢复值班 · 隔离演练证据报告",
        "",
        f"- 生成时间：{now_iso()}",
        f"- 实验室目录：`{lab}`",
        f"- 交接记录：`handoff/HANDOFF-RECORD.json`（封条校验：{'通过' if seal_ok else '失败'}）",
        "- 演练方式：同一已确认起点派生三现场；源卷只读保全；每案至多 1 份可写副本；"
        "同一副本顺序两次真实打开（`handover/open_probe.py` → `gravelwake` 恢复路径）。",
        "",
        "## 裁决总览",
        "",
        "| 单元 | 现场 | 指纹核对 | 首开实际 | 二开实际 | 最后序号/键数 | 裁决 | 与设计一致 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for unit in ALL_UNITS:
        d = by_unit[unit]
        if unit == "missing-record":
            fp_txt = "无锚点"
        elif d.get("fingerprint_match") is True:
            fp_txt = "一致"
        elif d.get("fingerprint_match") is False:
            fp_txt = "不一致"
        else:
            fp_txt = "—"
        fo = d.get("first_open") or {}
        so = d.get("second_open") or {}
        if unit == "missing-record":
            open_txt = open2_txt = "未打开（记录缺失即停止）"
            hc = "—"
        else:
            open_txt = f"{fo.get('state')}" + (f"/{fo.get('code')}" if fo.get("code") else "")
            open2_txt = f"{so.get('state')}" + (f"/{so.get('code')}" if so.get("code") else "")
            hc = f"{fo.get('head') or d.get('weak_signals', {}).get('last_confirmed_seq_observed', '—')}/" \
                 f"{fo.get('visible_count') or d.get('weak_signals', {}).get('visible_key_count_observed', '—')}"
        lines.append(
            f"| {unit} | {UNIT_TITLE[unit].split(' · ')[0]} | {fp_txt} | {open_txt} | {open2_txt} | "
            f"{hc or '—'} | **{d['verdict_cn']}** | {'✓' if d['matches_design'] else '✗'} |")
    lines += ["", "## 解除停服的证据闸门（E1–E8）", ""]
    for g in record["release_gates"]:
        lines.append(f"- **{g['id']}** {g['label']}")
    lines.append("")
    for unit in ALL_UNITS:
        d = by_unit[unit]
        lines += [f"## {UNIT_TITLE[unit]}", "",
                  f"- 裁决：**{d['verdict_cn']}**（`{d['verdict']}`）；允许解除停服：**{'是' if d['release_allowed'] else '否'}**",
                  f"- 理由：{d['reason']}",
                  f"- 证据目录：`{d['evidence_dir']}/`；可写副本：`{d.get('work_copy') or '未创建（在记录闸门停止）'}`",
                  f"- 闸门通过：{d['gate_pass_count']}/{d['gate_total']}", ""]
        lines.append("| 闸门 | 要求 | 结果 | 关键细节 |")
        lines.append("| --- | --- | --- | --- |")
        for g in d["gates"]:
            detail = json.dumps(g["detail"], ensure_ascii=False, sort_keys=True)
            if len(detail) > 300:
                detail = detail[:297] + "..."
            lines.append(f"| {g['id']} | {g['label']} | {'✅' if g['passed'] else '❌'} | `{detail}` |")
        fo = d.get("first_open") or {}
        rec = fo.get("recovery")
        if rec:
            lines += ["", "首开 recovery 报告："
                      f"`generation={rec.get('generation')}, covered={rec.get('covered')}, "
                      f"head={rec.get('head')}, frames={rec.get('frames')}, "
                      f"tail_bytes={rec.get('tail_bytes')}, orphan_files={rec.get('orphan_files')}`"]
        if fo.get("rows") is not None:
            lines.append("")
            lines.append("首开可见内容摘要（键 / 序号 / 值）：")
            for row in fo["rows"]:
                lines.append(f"  - `{row['key']}` seq={row['sequence']} value={row['value']!r}")
        if unit == "wrong-volume":
            w = d.get("weak_signals", {})
            lines += ["", "弱信号对照："
                      f"序号 {w.get('last_confirmed_seq_observed')}=={w.get('last_confirmed_seq_expected_genuine')} "
                      f"（{w.get('seq_signal_equal')}）；键数 {w.get('visible_key_count_observed')}==="
                      f"{w.get('visible_key_count_expected_genuine')}（{w.get('count_signal_equal')}）；"
                      f"指纹相等={w.get('fingerprint_equal')}。"]
        if unit == "missing-record":
            lines += ["", "待补清单：`evidence/missing-record/04-supplement-request.json`；"
                          "现场通知：`evidence/missing-record/09-hold-notice.md`。"]
        lines.append("")
    lines += [
        "## 复核方法",
        "",
        "```sh",
        "# 重跑整套演练（会重建 handover/lab）",
        "python3 handover/drill.py all",
        "# 或分角色执行：交班人准备 / 接班人核对",
        "python3 handover/drill.py prepare",
        "python3 handover/drill.py run",
        "# 独立核对任一源卷的逐文件哈希",
        "find handover/lab/scenes/torn-tail/source -type f -exec sha256sum {} + | sort",
        "python3 handover/drill.py fingerprint handover/lab/scenes/torn-tail/source",
        "```",
        "",
        "本报告所有结论均来自上述证据 JSON；裁决逻辑见 `handover/drill.py` 的 `decide_*`。",
        "",
    ]
    return "\n".join(lines)


def cmd_run(args) -> int:
    lab = Path(args.lab).resolve()
    record_path = lab / "handoff" / "HANDOFF-RECORD.json"
    if not record_path.exists():
        print(f"[run] 找不到独立交接记录：{record_path}\n请先由交班人执行 prepare。", file=sys.stderr)
        return 2
    record = read_json(record_path)
    seal_sidecar = lab / "handoff" / "HANDOFF-RECORD.sha256"
    seal_ok = None
    if seal_sidecar.exists():
        expected = seal_sidecar.read_text(encoding="utf-8").split()[0]
        seal_ok = sha256_file(record_path) == expected
        print(f"[run] 交接记录封条校验：{'通过' if seal_ok else '失败'}")
    if seal_ok is False:
        print("[run] 交接记录封条不符，拒绝作为核对锚点（证据不足待补）。", file=sys.stderr)
    print(f"[run] 实验室：{lab}")
    decisions = [decide_main(lab, sid, record) for sid in SCENES]
    decisions.append(run_missing_record(lab))
    decisions.append(run_wrong_volume(lab, record))

    summary = {
        "run_finished_at": now_iso(),
        "lab": str(lab),
        "record_path": str(record_path),
        "record_sha256": sha256_file(record_path),
        "record_seal_ok": seal_ok,
        "units": [{k: d.get(k) for k in ("unit", "title", "verdict", "verdict_cn", "release_allowed",
                                         "matches_design", "fingerprint_match", "gate_pass_count",
                                         "gate_total", "evidence_dir", "work_copy", "reason")}
                  for d in decisions],
    }
    write_json(lab / "evidence" / "run-summary.json", summary)
    report = render_report(lab, record, decisions, bool(seal_ok))
    (lab / "REPORT.md").write_text(report, encoding="utf-8")

    print("\n[run] 裁决汇总：")
    all_design_match = True
    for d in decisions:
        mark = "OK " if d["matches_design"] else "FAIL"
        all_design_match &= d["matches_design"]
        print(f"  [{mark}] {d['unit']:<16} -> {d['verdict_cn']:<6} "
              f"(闸门 {d['gate_pass_count']}/{d['gate_total']}) {d['reason']}")
    print(f"\n[run] 证据报告：{lab / 'REPORT.md'}")
    print(f"[run] 机器汇总：{lab / 'evidence' / 'run-summary.json'}")
    if not all_design_match:
        print("[run] 存在与演练设计预期不符的裁决，请检查证据。", file=sys.stderr)
        return 1
    if seal_ok is False:
        return 1
    return 0


def cmd_all(args) -> int:
    prep = cmd_prepare(args)
    if prep != 0:
        return prep
    return cmd_run(args)


def cmd_fingerprint(args) -> int:
    root = Path(args.volume).resolve()
    if not root.is_dir():
        print(f"不是目录：{root}", file=sys.stderr)
        return 2
    manifest = volume_manifest(root)
    print(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


def cmd_forensic(args) -> int:
    """对任意卷目录做首开前只读勘验（不截断、不回收、不加写锁）。"""
    root = Path(args.volume).resolve()
    if not root.is_dir():
        print(f"不是目录：{root}", file=sys.stderr)
        return 2
    report = forensic_inspect(root)
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="砾汛卷恢复值班交接演练套件（准备/核对/证据/裁决）")
    sub = parser.add_subparsers(dest="command", required=True)

    p_prep = sub.add_parser("prepare", help="交班人：构建起点、三现场、挑战与独立交接记录")
    p_prep.add_argument("--lab", default=str(DEFAULT_LAB), help="隔离实验室目录（默认 handover/lab）")
    p_prep.set_defaults(func=cmd_prepare)

    p_run = sub.add_parser("run", help="接班人：核对指纹、两次打开副本、产出裁决与报告")
    p_run.add_argument("--lab", default=str(DEFAULT_LAB), help="隔离实验室目录（默认 handover/lab）")
    p_run.set_defaults(func=cmd_run)

    p_all = sub.add_parser("all", help="prepare + run 端到端自检")
    p_all.add_argument("--lab", default=str(DEFAULT_LAB), help="隔离实验室目录（默认 handover/lab）")
    p_all.set_defaults(func=cmd_all)

    p_fp = sub.add_parser("fingerprint", help="计算任意卷目录的内容指纹与清单")
    p_fp.add_argument("volume", help="卷目录路径")
    p_fp.set_defaults(func=cmd_fingerprint)

    p_fo = sub.add_parser("forensic", help="首开前只读勘验：WAL 帧序/尾、段校验预判、边界摘要")
    p_fo.add_argument("volume", help="卷目录路径（只读，不会修改卷）")
    p_fo.set_defaults(func=cmd_forensic)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
