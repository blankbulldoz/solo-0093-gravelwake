"""端到端值班交接演练：短段拒开 + 只读取证 + 双断点样本对照。

本脚本用项目自身的写入/落盘路径构造“同一已落盘起点”，再复制成两份离线样本：

* 两份样本都把清单引用的同一个已发布段截短 2 字节 —— 真实启动（``python3 -m
  gravelwake``）与 ``recovery.mount`` 都必须以 ``run-invalid`` 拒绝打开；
* 两份样本保留逐字节相同的已验证 WAL 前缀，其中包含更新、删除和再次写入，
  并填充到接近 2 MiB（不超过 2 MiB）；
* 样本 A 追加一个未写完的尾帧（``torn-tail`` 断点）；
* 样本 B 跳过一个序号再追加一个校验完整的帧（``sequence-gap`` 断点）；
* 用固定 200 个键分别查询两份样本，逐键对照结论与可回查修订，并与构造预言一致；
* 取证前后对样本目录全部文件做 SHA-256 内容摘要核对，证明入口只读；
* 测量 CLI 端到端（含进程启动）与只读 HTTP 入口的耗时，2 MiB 日志下须 ≤ 2 秒。

用法（在项目根目录）::

    python3 examples/forensic_compare.py
    python3 examples/forensic_compare.py --keep --dir /tmp/gw-forensic-inspect
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from time import perf_counter
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from gravelwake.catalog import Catalog  # noqa: E402
from gravelwake.encoding import encode  # noqa: E402
from gravelwake.errors import VolumeError  # noqa: E402
from gravelwake.forensics import (  # noqa: E402
    MAX_FORENSIC_KEYS,
    fingerprint_volume,
    query_forensics,
)
from gravelwake.frames import pack  # noqa: E402
from gravelwake.recovery import mount  # noqa: E402
from gravelwake.wait import finish_job  # noqa: E402
from gravelwake.engine import Volume  # noqa: E402

LIMIT_SECONDS = 2.0
TWO_MIB = 2 * 1024 * 1024
PREFIX_TARGET = 2_040_000  # 约 1.945 MiB，加上断点尾帧后仍 < 2 MiB
BULK_FRAME_KEYS = 24
BULK_PAD = 3600
TRUNCATE_RUN_BYTES = 2  # 与内置 short-run 故障一致：裁掉段尾，摘要与行边界同时失效

KEYS = [f"forensic/k{i:03d}" for i in range(MAX_FORENSIC_KEYS)]
UP_KEYS = KEYS[0:50]      # 多次更新，最终仍为 update
DEL_KEYS = KEYS[50:100]   # 先写后删，最终为 delete
REW_KEYS = KEYS[100:150]  # 写 -> 删 -> 再次写入，最终为 update
RUN_ONLY_KEYS = KEYS[150:180]  # 只存在于已发布段基线
BP_KEYS = KEYS[180:200]   # 首次出现在断点处


class DrillFailure(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise DrillFailure(message)


def pack_frame(sequence, rows):
    """rows: [(key, value_or_None), ...] -> 完整 WAL 帧字节。"""
    return pack(encode([sequence, [[key, value] for key, value in rows]]))


def append_bytes(path, data):
    with path.open("ab") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def write_bytes(path, data):
    with path.open("wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def build_shared_prefix(covered):
    """构造两份样本逐字节相同的已验证日志前缀，并返回结论预言与帧坐标。"""
    buf = bytearray()
    sequence = covered + 1
    winner = {}

    def add_history(rows, tracked):
        nonlocal sequence
        data = pack_frame(sequence, rows)
        offset = len(buf)
        buf.extend(data)
        for index, (key, value) in enumerate(rows):
            if key in tracked:
                winner[key] = {
                    "status": "deleted" if value is None else "updated",
                    "revision": sequence,
                    "value": value,
                    "evidence": {
                        "log": None,  # 由调用方按样本清单补入文件名
                        "frame_offset": offset,
                        "frame_length": len(data),
                        "sequence": sequence,
                        "record_index": index,
                    },
                }
        sequence += 1

    tracked = set(UP_KEYS) | set(DEL_KEYS) | set(REW_KEYS)

    # 第 1 帧（水位 +1）：150 个键的首次落盘后写入。
    first_rows = []
    for key in UP_KEYS:
        first_rows.append((key, "初写·基岩" if key == UP_KEYS[0] else f"post1/{key}"))
    for key in DEL_KEYS:
        first_rows.append((key, f"post1/{key}"))
    for key in REW_KEYS:
        first_rows.append((key, f"post1/{key}"))
    add_history(first_rows, tracked)
    first_seq = covered + 1

    # 第 2 帧：UP 二次更新；DEL 与 REW 下墓碑。
    second_rows = [(key, f"post2/{key}") for key in UP_KEYS]
    second_rows.extend((key, None) for key in DEL_KEYS)
    second_rows.extend((key, None) for key in REW_KEYS)
    add_history(second_rows, tracked)

    # 第 3 帧：UP 最终更新；REW 删后再次写入（复活）。
    third_rows = [(key, f"final/{key}") for key in UP_KEYS]
    third_rows.extend((key, f"rewritten/{key}") for key in REW_KEYS)
    add_history(third_rows, tracked)

    history_frames = 3

    # 填充帧：独立 bulk 键 + 长值，把已验证日志精确撑到 PREFIX_TARGET。
    while True:
        candidate = pack_frame(
            sequence,
            [(f"bulk/b{sequence:04d}-{i:02d}", "x" * BULK_PAD)
             for i in range(BULK_FRAME_KEYS)],
        )
        if len(buf) + len(candidate) + 4096 > PREFIX_TARGET:
            break
        buf.extend(candidate)
        sequence += 1
        history_frames += 1

    # 末帧用可调填充长度精确对齐目标字节数（每值不超过 4096 UTF-8 字节）。
    tune_keys = [f"bulk/t{sequence:04d}-{i:02d}" for i in range(BULK_FRAME_KEYS)]
    tune_base = pack_frame(sequence, [(key, "x") for key in tune_keys])
    extra = PREFIX_TARGET - len(buf) - len(tune_base)
    require(extra >= 0, f"填充对齐余量为负：{extra}")
    per, remainder = divmod(extra, BULK_FRAME_KEYS)
    pads = [1 + per + (1 if i < remainder else 0) for i in range(BULK_FRAME_KEYS)]
    require(all(1 <= pad <= 4096 for pad in pads), "填充值超出单值 4096 字节上限")
    tune_data = pack_frame(sequence, [(key, "x" * pad) for key, pad in zip(tune_keys, pads)])
    buf.extend(tune_data)
    history_frames += 1
    require(len(buf) == PREFIX_TARGET, f"共享日志长度 {len(buf)} != {PREFIX_TARGET}")

    next_sequence = sequence + 1
    return bytes(buf), winner, {
        "covered": covered,
        "first_sequence": first_seq,
        "last_sequence": sequence,
        "frames_accepted": history_frames,
        "next_sequence": next_sequence,
    }


def build_samples(work):
    """构造基础落盘卷并复制出 A/B 两份受损离线样本。"""
    base = work / "base"
    with Volume(base) as volume:
        receipt = volume.commit([
            {"key": key, "value": f"seg-base/{key}/v0"} for key in KEYS[:180]
        ])
        require(receipt["sequence"] == 1, "基础样本应从序号 1 开始")
        flushed = finish_job(volume, "flush")
    base_catalog = Catalog.load(base)
    covered = flushed["covered"]
    require(covered == base_catalog.covered == 1, "落盘水位应为 1")
    run_name = base_catalog.runs[0].name
    run_original = (base / run_name).read_bytes()
    prefix, winner, meta = build_shared_prefix(covered)

    samples = {}
    for label, suffix in (("a-torn-tail", "sample-a"), ("b-sequence-gap", "sample-b")):
        sample = work / suffix
        shutil.copytree(base, sample)
        catalog = Catalog.load(sample)
        require(catalog.log == base_catalog.log and catalog.runs[0].name == run_name,
                "两份样本必须继承同一清单、同一 WAL 名与同一发布段")

        # 各自截短同一个已发布段（相同的裁切字节）。
        run_path = sample / run_name
        run_raw = run_path.read_bytes()
        require(run_raw == run_original, "复制后的发布段应与基础卷一致")
        write_bytes(run_path, run_raw[:-TRUNCATE_RUN_BYTES])

        log_path = sample / catalog.log
        append_bytes(log_path, prefix)
        if label == "a-torn-tail":
            tail_full = pack_frame(meta["next_sequence"],
                                   [(key, f"tail-frame/{key}") for key in BP_KEYS])
            # 未写完的尾帧：完整帧尾裁掉 9 字节，帧头仍声明完整载荷长度。
            append_bytes(log_path, tail_full[:-9])
            breakpoint_expect = {
                "kind": "torn-tail", "offset": len(prefix),
                "expected_sequence": meta["next_sequence"], "actual_sequence": None,
            }
        else:
            gap_frame = pack_frame(meta["next_sequence"] + 1,
                                   [(key, f"gap-frame/{key}") for key in BP_KEYS])
            append_bytes(log_path, gap_frame)
            breakpoint_expect = {
                "kind": "sequence-gap", "offset": len(prefix),
                "expected_sequence": meta["next_sequence"],
                "actual_sequence": meta["next_sequence"] + 1,
            }
        samples[label] = {
            "path": sample,
            "catalog": catalog,
            "run_name": run_name,
            "run_original_bytes": len(run_original),
            "breakpoint_expect": breakpoint_expect,
        }
    return samples, winner, meta


def normal_startup_refusal(sample):
    """用真实 CLI 启动受损卷，保留“照常启动被拒绝”的结果。"""
    proc = subprocess.run(
        [sys.executable, "-m", "gravelwake", "--data", str(sample), "--port", "0"],
        cwd=ROOT, capture_output=True, text=True, timeout=30,
    )
    stderr = (proc.stderr or "").strip()
    code = None
    for candidate in ("run-invalid", "wal-order", "catalog-invalid"):
        if candidate in stderr:
            code = candidate
            break
    try:
        mount(sample)
        mount_code = "opened"
    except VolumeError as exc:
        mount_code = exc.code
    return {
        "cli_returncode": proc.returncode,
        "cli_code": code,
        "cli_stderr_last": stderr.splitlines()[-1] if stderr.splitlines() else "",
        "mount_code": mount_code,
        "refused_as_run_invalid": (
            proc.returncode == 2 and code == "run-invalid" and mount_code == "run-invalid"
        ),
    }


def run_cli_forensic(sample, keys_file):
    started = perf_counter()
    proc = subprocess.run(
        [sys.executable, "-m", "gravelwake.forensics",
         "--volume", str(sample), "--keys-file", str(keys_file)],
        cwd=ROOT, capture_output=True, text=True, timeout=15,
    )
    elapsed = perf_counter() - started
    require(proc.returncode == 0,
            f"取证 CLI 失败（{proc.returncode}）：{proc.stderr[-500:]}")
    try:
        report = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise DrillFailure(f"取证 CLI 输出不是 JSON：{exc}\n{proc.stdout[-500:]}")
    return report, elapsed


def run_http_forensic(sample):
    server = subprocess.Popen(
        [sys.executable, "-m", "gravelwake.forensics",
         "--serve", "--volume", str(sample), "--host", "127.0.0.1", "--port", "0"],
        cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        line = server.stdout.readline()
        require("http://127.0.0.1:" in line, f"取证 HTTP 入口未报告地址：{line!r}")
        port = line.split("http://127.0.0.1:", 1)[1].split()[0]
        url = f"http://127.0.0.1:{port}/api/forensic"
        request = Request(url, json.dumps({"keys": KEYS}).encode("utf-8"),
                          {"Content-Type": "application/json"}, method="POST")
        started = perf_counter()
        try:
            with urlopen(request, timeout=10) as response:
                payload = json.loads(response.read())
        except HTTPError as exc:
            raise DrillFailure(f"HTTP 取证返回 {exc.code}: {exc.read()[:300]!r}") from exc
        elapsed = perf_counter() - started
        return payload, elapsed, url
    finally:
        server.terminate()
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait(timeout=5)


def oracle_results(winner, log_name_by_label):
    results = []
    for key in KEYS:
        win = winner.get(key)
        if win is None:
            if key in BP_KEYS:
                reason, seen = "first-seen-at-breakpoint", True
            else:
                reason, seen = "absent-from-accepted-log", False
            results.append({
                "key": key, "status": "unknown", "revision": None, "value": None,
                "evidence": None, "unknown_reason": reason,
                "seen_in_unaccepted_bytes": seen,
            })
        else:
            evidence = dict(win["evidence"])
            evidence["log"] = log_name_by_label
            results.append({
                "key": key,
                "status": win["status"],
                "revision": win["revision"],
                "value": win["value"],
                "evidence": evidence,
                "unknown_reason": None,
                "seen_in_unaccepted_bytes": False,
            })
    return results


def digest_list(fingerprint):
    return [{"path": name, "bytes": item["bytes"], "sha256": item["sha256"]}
            for name, item in sorted(fingerprint.items())]


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--keep", action="store_true", help="结束后保留临时卷目录")
    parser.add_argument("--dir", type=Path, default=None, help="指定工作目录（隐含 --keep）")
    args = parser.parse_args()

    if args.dir is not None:
        work = args.dir.resolve()
        work.mkdir(parents=True, exist_ok=True)
        cleanup = False
    else:
        temp = tempfile.TemporaryDirectory(prefix="gw-forensic-")
        work = Path(temp.name)
        cleanup = not args.keep

    keys_file = work / "keys-200.json"
    keys_file.write_text(json.dumps(KEYS, ensure_ascii=False), encoding="utf-8")

    try:
        samples, winner, meta = build_samples(work)

        # 1) 正常启动拒绝结果（两份样本都必须保留 run-invalid）。
        normal = {label: normal_startup_refusal(info["path"])
                  for label, info in samples.items()}
        for label, result in normal.items():
            require(result["refused_as_run_invalid"],
                    f"{label} 正常启动未按 run-invalid 拒绝：{result}")

        # 2) 取证前摘要。
        before = {label: fingerprint_volume(info["path"]) for label, info in samples.items()}

        # 3) 200 键查询：库 API + CLI 端到端（计时）+ A 样本 HTTP 入口（计时）。
        reports = {}
        timings = {}
        for label, info in samples.items():
            api_started = perf_counter()
            api_report = query_forensics(info["path"], KEYS)
            api_ms = (perf_counter() - api_started) * 1000
            cli_report, cli_elapsed = run_cli_forensic(info["path"], keys_file)
            require(cli_report["results"] == api_report["results"],
                    f"{label} CLI 与库 API 结论不一致")
            reports[label] = cli_report
            timings[label] = {"api_ms": round(api_ms, 2),
                              "cli_elapsed_s": round(cli_elapsed, 4),
                              "cli_ms": round(cli_elapsed * 1000, 2)}
            require(cli_elapsed <= LIMIT_SECONDS,
                    f"{label} CLI 取证耗时 {cli_elapsed:.3f}s 超过 {LIMIT_SECONDS}s")

        http_report, http_elapsed, http_url = run_http_forensic(samples["a-torn-tail"]["path"])
        timings["a-torn-tail"]["http_ms"] = round(http_elapsed * 1000, 2)
        require(http_elapsed <= LIMIT_SECONDS,
                f"HTTP 取证耗时 {http_elapsed:.3f}s 超过 {LIMIT_SECONDS}s")
        require(http_report["results"] == reports["a-torn-tail"]["results"],
                "HTTP 入口与 CLI/API 结论不一致")

        # 4) 取证后摘要并逐文件比对。
        after = {label: fingerprint_volume(info["path"]) for label, info in samples.items()}
        digest_check = {}
        for label in samples:
            unchanged = before[label] == after[label]
            digest_check[label] = {
                "unchanged": unchanged,
                "files_before": digest_list(before[label]),
                "files_after": digest_list(after[label]),
            }
            require(unchanged, f"{label} 取证前后卷文件摘要发生变化（入口非只读）")

        # 5) 断点分类与日志体量。
        for label, info in samples.items():
            log = reports[label]["log"]
            expect = info["breakpoint_expect"]
            bp = log["breakpoint"]
            require(bp is not None and all(bp.get(k) == v for k, v in expect.items()),
                    f"{label} 断点分类不符：期望 {expect}，实际 {bp}")
            require(meta["frames_accepted"] == log["frames_accepted"],
                    f"{label} 采信帧数不符：{log['frames_accepted']}")
            require(TWO_MIB - 128 * 1024 <= log["bytes"] <= TWO_MIB,
                    f"{label} 日志 {log['bytes']} 字节不在“接近且不超过 2 MiB”区间")
            require(reports[label]["counts"] == {"updated": 100, "deleted": 50, "unknown": 50},
                    f"{label} 结论计数不符：{reports[label]['counts']}")
            runs = reports[label]["published_runs"]
            require(len(runs) == 1 and runs[0]["digest_ok"] is False
                    and runs[0]["bytes"] == info["run_original_bytes"] - TRUNCATE_RUN_BYTES,
                    f"{label} 已发布段短损证据不符：{runs}")

        # 5b) 两份样本的已验证日志前缀必须逐字节相同，发布段裁切结果也相同。
        path_a = samples["a-torn-tail"]["path"]
        path_b = samples["b-sequence-gap"]["path"]
        log_a = (path_a / samples["a-torn-tail"]["catalog"].log).read_bytes()
        log_b = (path_b / samples["b-sequence-gap"]["catalog"].log).read_bytes()
        shared_prefix_identical = log_a[:PREFIX_TARGET] == log_b[:PREFIX_TARGET]
        run_a = (path_a / samples["a-torn-tail"]["run_name"]).read_bytes()
        run_b = (path_b / samples["b-sequence-gap"]["run_name"]).read_bytes()
        shortened_run_identical = run_a == run_b
        require(shared_prefix_identical, "两份样本的已验证日志前缀不相同")
        require(shortened_run_identical, "两份样本截短后的发布段不相同")

        # 6) 两份样本 200 键结论逐键对照。
        results_a = reports["a-torn-tail"]["results"]
        results_b = reports["b-sequence-gap"]["results"]
        require(results_a == results_b, "两份样本的 200 键结论不一致")

        log_names = {label: info["catalog"].log for label, info in samples.items()}
        oracle_a = oracle_results(winner, log_names["a-torn-tail"])
        oracle_b = oracle_results(winner, log_names["b-sequence-gap"])
        require(results_a == oracle_a, "A 样本结论与构造预言不符")
        require(results_b == oracle_b, "B 样本结论与构造预言不符")

        # 7) 200 键上限约束。
        over_limit = KEYS + ["forensic/k200-extra"]
        require(len(over_limit) == 201, "测试键构造错误")
        try:
            query_forensics(samples["a-torn-tail"]["path"], over_limit)
            cap_rejected = False
        except Exception as exc:  # noqa: BLE001
            cap_rejected = isinstance(exc, (ValueError,)) or type(exc).__name__ == "RequestError"
        require(cap_rejected, "201 个键的查询未被拒绝")
        cap_proc = subprocess.run(
            [sys.executable, "-m", "gravelwake.forensics",
             "--volume", str(samples["a-torn-tail"]["path"]),
             "--keys-json", json.dumps(over_limit)],
            cwd=ROOT, capture_output=True, text=True, timeout=15,
        )
        require(cap_proc.returncode == 2 and "200" in cap_proc.stderr,
                f"CLI 未按上限拒绝 201 键：rc={cap_proc.returncode} stderr={cap_proc.stderr[-200:]}")

        max_cli_s = max(timings[label]["cli_elapsed_s"] for label in samples)
        report = {
            "verdict": "PASS",
            "workdir": str(work),
            "key_count": MAX_FORENSIC_KEYS,
            "key_classes": {
                "updated_final_rewritten": len(UP_KEYS) + len(REW_KEYS),
                "deleted_final": len(DEL_KEYS),
                "unknown_only_in_published_run": len(RUN_ONLY_KEYS),
                "unknown_first_at_breakpoint": len(BP_KEYS),
            },
            "shared_prefix": {
                "bytes": PREFIX_TARGET,
                "covered_watermark": meta["covered"],
                "start_sequence": meta["covered"] + 1,
                "accepted_frames": meta["frames_accepted"],
                "next_sequence": meta["next_sequence"],
            },
            "normal_startup": normal,
            "breakpoints": {
                label: reports[label]["log"]["breakpoint"] for label in samples
            },
            "log_sizes": {label: reports[label]["log"]["bytes"] for label in samples},
            "published_runs": {
                label: reports[label]["published_runs"] for label in samples
            },
            "comparison": {
                "results_identical_between_samples": True,
                "matches_construction_oracle": True,
                "keys_compared": len(KEYS),
                "shared_log_prefix_byte_identical": shared_prefix_identical,
                "shortened_run_byte_identical": shortened_run_identical,
            },
            "digest_check": digest_check,
            "timings": {
                **timings,
                "http_a_url": http_url,
                "limit_seconds": LIMIT_SECONDS,
                "max_cli_elapsed_s": max_cli_s,
                "within_2s": max_cli_s <= LIMIT_SECONDS and http_elapsed <= LIMIT_SECONDS,
            },
            "key_limit_check": {"max_keys": MAX_FORENSIC_KEYS, "rejects_201": True},
            "counts": reports["a-torn-tail"]["counts"],
            "results": results_a,
        }
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0
    except DrillFailure as exc:
        print(json.dumps({"verdict": "FAIL", "error": str(exc)}, ensure_ascii=False, indent=2),
              file=sys.stdout)
        return 1
    finally:
        if cleanup:
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(run())
