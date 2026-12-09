#!/usr/bin/env python3
"""值班交接（只读检查 / 按依据应用）端到端验证。

脚本与被操作的卷目录完全隔离：所有卷都在独立临时目录中，脚本只通过
子进程调用 `python -m gravelwake ...`，自身不向卷目录写入任何模块。
"""
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
# 父脚本建议以 `python3 -I` 运行；子进程为普通模式，用 PYTHONPATH 锁定工作区源码。
ENV = {**os.environ, "PYTHONPATH": str(ROOT), "PYTHONDONTWRITEBYTECODE": "1"}

from gravelwake.catalog import Catalog  # noqa: E402
from gravelwake.encoding import encode  # noqa: E402
from gravelwake.engine import Volume  # noqa: E402
from gravelwake.fixtures import transect  # noqa: E402
from gravelwake.frames import pack  # noqa: E402
from gravelwake.wait import finish_job  # noqa: E402


def run(*args, check=True):
    proc = subprocess.run([sys.executable, "-m", "gravelwake", *args],
                          cwd=ROOT, env=ENV, capture_output=True, text=True)
    if check and proc.returncode != 0:
        raise AssertionError(f"命令失败 {args} -> {proc.returncode}\n{proc.stderr}")
    return proc


def inspect_cli(root, handoff=None):
    args = ["inspect", "--data", str(root)]
    if handoff:
        args += ["--handoff", str(handoff)]
    proc = run(*args)
    return json.loads(proc.stdout)


def apply_cli(root, handoff):
    return run("apply", "--data", str(root), "--handoff", str(handoff), check=False)


def open_cli(root):
    return run("open", "--data", str(root), check=False)


def snapshot(root):
    """卷内项目文件名、大小与内容摘要；检查前后改动数必须为 0。"""
    entries = {}
    for path in sorted(root.iterdir(), key=lambda item: item.name):
        if path.name == "writer.lock" or not path.is_file():
            continue
        entries[path.name] = (path.stat().st_size, _sha256(path))
    return entries


def _sha256(path):
    import hashlib
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def diff_count(before, after):
    names = set(before) | set(after)
    return sum(1 for name in names if before.get(name) != after.get(name))


def build_volume(root, case):
    """用正常服务路径造卷：含已落盘段、未落盘的合法提交和一个可回收旧文件。"""
    fixture = transect()
    with Volume(root) as volume:
        volume.commit(fixture["first"])
        finish_job(volume, "flush")
        volume.commit(fixture["third"])  # 合法但未落盘的提交，留在当前 WAL
        catalog = volume._catalog
        old_log = catalog.log
    # 制造一个清单不再引用、但属于本项目的可回收旧文件（空 WAL 壳）。
    orphan = root / "log-0123456789abcdef0123456789abcdef.gwl"
    orphan.touch()
    fd = os.open(orphan, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    _damage(root, case)
    return old_log


def _damage(root, case):
    catalog = Catalog.load(root)
    sequence = catalog.covered + 1
    if case == "clean-tail":
        return  # 只保留合法未落盘提交，不追加任何损坏帧
    pending = transect()["pending"]
    pairs = [[item["key"], item["value"]] for item in pending]
    first = pack(encode([sequence, pairs]))
    if case == "torn-tail":
        data = first[:-7]
    else:
        second = pack(encode([sequence + 1, [["ridge/k13", "次序样本"]]]))
        data = second + first  # 两个帧都完整，但帧序倒置
    with (root / catalog.log).open("ab") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def check_report_fields(report, *, tail_expected, reclaim_expected):
    assert report["schema"] == "gravelwake-handoff/1"
    assert report["catalog"]["covered"] == 1
    replay = report["replay"]
    if report["state"] == "refused":
        # 拒绝态不承诺任何可重放尾部，水位之后没有可确认的提交。
        assert replay is None
    else:
        # 水位 1 之后有一个合法未落盘提交（序号 2），损坏帧不计入可确认尾部。
        assert replay["head"] == 2, replay
        assert replay["frames"] == 1, replay
        assert {row["key"] for row in replay["pending"]} == {"ridge/k07", "shoal/a21"}
        assert (replay["tail_bytes"] > 0) == tail_expected, replay
    names = [item["name"] for item in report["reclaimable"]]
    assert len(names) == reclaim_expected, names
    assert all(item["digest"] and item["bytes"] >= 0 for item in report["manifest"])


def scenario_immutable_inspect(directory, name, case, *, tail_expected):
    root = Path(directory)
    build_volume(root, case)
    before = snapshot(root)
    handoff = Path(directory + "-handoff.json")
    report = inspect_cli(root, handoff)
    after = snapshot(root)
    changed = diff_count(before, after)
    assert changed == 0, f"{name}: 检查改动了 {changed} 个卷文件"
    check_report_fields(report, tail_expected=tail_expected, reclaim_expected=1)
    assert handoff.is_file()
    assert json.loads(handoff.read_text()) == report
    # 再检查一次仍为只读且结论一致。
    again = inspect_cli(root)
    assert diff_count(before, snapshot(root)) == 0
    assert again["manifest"] == report["manifest"]
    return root, handoff, report


def test_torn_tail_flow():
    with tempfile.TemporaryDirectory(prefix="gw-handoff-torn-") as directory:
        root, handoff, report = scenario_immutable_inspect(
            directory, "torn", "torn-tail", tail_expected=True)
        # 经现有启动入口：保留合法提交并完成清理。
        first = open_cli(root)
        assert first.returncode == 0, first.stderr
        opened = json.loads(first.stdout)
        assert opened["state"] == "opened"
        assert opened["recovery"]["head"] == 2
        assert opened["recovery"]["tail_bytes"] == report["replay"]["tail_bytes"]
        assert opened["recovery"]["orphan_files"] == 1
        assert opened["scan"]["sequence"] == 2
        assert {row["key"] for row in opened["scan"]["rows"]} == {
            "ridge/k07", "shoal/a14", "shoal/a19", "shoal/a21"}
        # 可回收旧文件已删除，尾帧已截断。
        names = {p.name for p in root.iterdir()}
        assert "log-0123456789abcdef0123456789abcdef.gwl" not in names
        log_size = (root / report["catalog"]["log"]).stat().st_size
        assert log_size == report["replay"]["valid_bytes"]
        # 二次打开不再清理：尾部与孤儿均为 0。
        second = open_cli(root)
        assert second.returncode == 0
        again = json.loads(second.stdout)
        assert again["recovery"]["orphan_files"] == 0
        assert again["recovery"]["tail_bytes"] == 0
        # 过期交接依据再应用：现场已变，明确失效且不动盘。
        stale = apply_cli(root, handoff)
        assert stale.returncode == 2, stale.stdout
        preserved = snapshot(root)
        assert "basis-stale" in stale.stderr
        assert snapshot(root) == preserved
    print("torn-tail: 检查零改动、启动清理幂等、过期依据被拒 ✓")


def test_reordered_flow():
    with tempfile.TemporaryDirectory(prefix="gw-handoff-reorder-") as directory:
        root, handoff, report = scenario_immutable_inspect(
            directory, "reorder", "reordered", tail_expected=False)
        assert report["state"] == "refused"
        assert report["error"]["code"] == "wal-order", report["error"]
        before = snapshot(root)
        for _ in range(2):
            proc = open_cli(root)
            assert proc.returncode == 2, proc.stdout
            assert "wal-order" in proc.stderr
            assert diff_count(before, snapshot(root)) == 0, "拒绝打开时卷被改动"
        # apply 复查时确认依据已无法支撑打开，拒绝动作并保全现场。
        applied = apply_cli(root, handoff)
        assert applied.returncode == 2 and "basis-stale" in applied.stderr
        assert snapshot(root) == before
    print("reordered: 两次打开均拒绝、检查与应用均保全现场 ✓")


def test_stale_basis_flow():
    with tempfile.TemporaryDirectory(prefix="gw-handoff-stale-") as directory:
        root = Path(directory)
        build_volume(root, "clean-tail")
        handoff = Path(directory + "-handoff.json")
        report = inspect_cli(root, handoff)
        assert report["state"] == "openable"
        assert len(report["reclaimable"]) == 1
        target = root / report["catalog"]["log"]
        size = target.stat().st_size
        # 应用前替换日志内容：文件名、长度、清单代次保持相同。
        raw = bytearray(target.read_bytes())
        raw[len(raw) // 2] ^= 0x5A
        target.write_bytes(raw)
        target.chmod(0o600)
        assert target.stat().st_size == size
        before = snapshot(root)
        proc = apply_cli(root, handoff)
        assert proc.returncode == 2, proc.stdout
        assert "basis-stale" in proc.stderr, proc.stderr
        after = snapshot(root)
        # 替换后的日志与待回收现场都必须原样保留。
        assert after == before
        names = {p.name for p in root.iterdir()}
        assert "log-0123456789abcdef0123456789abcdef.gwl" in names
        assert target.read_bytes() == bytes(raw)
        # 同一依据二次应用结论稳定。
        assert apply_cli(root, handoff).returncode == 2
        assert snapshot(root) == before
        print("stale-basis: 同长度替换被摘要比对识别、依据失效且现场保全 ✓")


def test_apply_happy_path_and_empty_inspect():
    with tempfile.TemporaryDirectory(prefix="gw-handoff-apply-") as directory:
        root = Path(directory)
        build_volume(root, "torn-tail")
        handoff = Path(directory + "-handoff.json")
        report = inspect_cli(root, handoff)
        assert report["replay"]["tail_bytes"] > 0
        proc = apply_cli(root, handoff)
        assert proc.returncode == 0, proc.stderr
        result = json.loads(proc.stdout)
        assert result["applied"]["truncated_bytes"] == report["replay"]["tail_bytes"]
        assert result["applied"]["reclaimed_files"] == 1
        # 同一依据再次应用：清单已变化，拒绝且不重复动作。
        again = apply_cli(root, handoff)
        assert again.returncode == 2 and "basis-stale" in again.stderr
    with tempfile.TemporaryDirectory(prefix="gw-handoff-empty-") as directory:
        root = Path(directory)
        report = inspect_cli(root)
        assert report["state"] == "empty" and report["manifest"] == []
        assert snapshot(root) == {}
    print("apply 正常路径幂等、空卷检查零改动 ✓")


if __name__ == "__main__":
    test_torn_tail_flow()
    test_reordered_flow()
    test_stale_basis_flow()
    test_apply_happy_path_and_empty_inspect()
    print("全部值班交接场景通过")
