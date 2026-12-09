"""Run a bounded workbench workflow against an isolated HTTP volume."""
import argparse
import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]


class Workbench:
    def __init__(self, address):
        self.address = address

    def call(self, endpoint, data=None, *, expected=200, method=None):
        body = json.dumps(data).encode() if data is not None else None
        request = Request(self.address + endpoint, body, {"Content-Type": "application/json"}, method=method)
        try:
            with urlopen(request, timeout=15) as result:
                status, payload = result.status, result.read()
        except HTTPError as err:
            with err:
                status, payload = err.code, err.read()
        if status not in (expected if isinstance(expected, tuple) else (expected,)):
            raise RuntimeError(f"{endpoint}: [{status}] {payload.decode()}")
        return json.loads(payload)

    def commit(self, changes, expected=200):
        return self.call("/api/commit", {"changes": changes}, expected=expected)

    def scan(self, **params):
        suffix = "?" + urlencode(params) if params else ""
        return self.call("/api/scan" + suffix)

    def status(self):
        return self.call("/api/volume")

    def job(self, kind):
        started = self.call("/api/maintenance", {"kind": kind})
        return self.finish(started)

    def finish(self, started):
        timeout = monotonic() + 15
        while monotonic() < timeout:
            job = self.status()["job"]
            if job["id"] != started["id"] or job["state"] == "failed":
                raise RuntimeError(f"作业未完成：{job}")
            if job["state"] == "complete":
                return job
            sleep(.008)
        raise TimeoutError("等待作业完成超时")


@contextmanager
def server(root):
    command = [sys.executable, "-m", "gravelwake", "--port", "0", "--data", str(root)]
    with subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, text=True) as process:
        try:
            line = process.stdout.readline()
            if "http://" not in line:
                raise RuntimeError(f"工作台未启动：{line}")
            yield Workbench(line.split()[1])
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def require(expression, message):
    if not expression:
        raise RuntimeError(message)


def atomic_commit(app):
    app.commit([{"key": "ridge/k07", "value": "基岩"}])
    with ThreadPoolExecutor(max_workers=2) as clients:
        def update(index):
            changes = [{"key": "ridge/k07", "value": str(index), "if_seq": 1},
                       {"key": f"ridge/k07-{index}", "value": "同批"}]
            return app.commit(changes, (200, 409))
        outcomes = list(clients.map(update, range(2)))
    good = [item for item in outcomes if "count" in item]
    rows = app.scan()["rows"]
    require(len(good) == 1 and good[0]["sequence"] == 2 and len(rows) == 2,
            "条件竞争未保持原子性")
    return {"outcomes": outcomes, "rows": rows}


def stable_scan(app):
    for item in app.call("/api/sample")["first"]:
        app.commit([item])
    pin = app.call("/api/views", {})["view"]
    first = app.scan(view=pin, lower="ridge/", upper="shoal/z", limit=1)
    app.commit(app.call("/api/sample")["second"])
    app.job("compact")
    rest = app.scan(view=pin, lower="ridge/", upper="shoal/z", after=first["next_after"])
    latest = app.scan(lower="ridge/", upper="shoal/z")
    require([r["key"] for r in first["rows"] + rest["rows"]] == ["ridge/k07", "shoal/a14", "shoal/a19"],
            "固定视图漏读或串读")
    require([r["key"] for r in latest["rows"]] == ["ridge/k07", "ridge/k09", "shoal/a19"],
            "最新读视图没有反映墓碑")
    app.call("/api/views/" + pin, method="DELETE")
    app.call(f"/api/scan?view={pin}", expected=410)
    return {"fixed": first["rows"] + rest["rows"], "latest": latest["rows"]}


def maintenance(app):
    sample = app.call("/api/sample")
    app.commit(sample["first"])
    app.job("flush")
    app.commit(sample["second"])
    app.job("flush")
    before = app.status()
    pin = app.call("/api/views", {})["view"]
    pending = app.call("/api/maintenance", {"kind": "compact"})
    with ThreadPoolExecutor(max_workers=2) as clients:
        receipt = clients.submit(app.commit, sample["third"])
        pinned = clients.submit(app.scan, view=pin)
        selected = pinned.result()
        ack = receipt.result()
    compacted = app.finish(pending)
    require(before["head"] == selected["sequence"] == 2 and ack["sequence"] == 3,
            "维护与最新提交的序号混用")
    require(len(before["runs"]) == 2 and compacted["result"]["output_runs"] == 1,
            "归并未发布新段")
    return {"job": compacted, "pinned": selected, "current": app.scan(), "volume": app.status()}


def recovery(app, cases):
    results = {}
    for case in cases:
        report = app.call("/api/rehearsal", {"case": case})
        first = report["first"]
        second = report["second"]
        require(report["same_class"], "重复重启的分类变化")
        if case in ("clean", "killed", "torn-tail"):
            require(report["same_view"] and first["recovery"]["frames"] == 1,
                    "复原未保留所有已确认批次")
            require((first["recovery"]["tail_bytes"] > 0) == (case == "torn-tail") and
                    second["recovery"]["tail_bytes"] == 0, "尾部截断不幂等")
        else:
            require(first["code"] == {"reordered": "wal-order", "short-run": "run-invalid"}[case],
                    "有问题的已发布数据被误判为可打开")
        results[case] = {"exit": report["exit_code"], "state": first["state"],
                         "head": first.get("scan", {}).get("sequence"), "code": first.get("code"),
                         "mount_ms": first["elapsed_ms"], "reopened_ms": second["elapsed_ms"]}
    require(app.status()["head"] == 0, "隔离演练修改了工作卷")
    return results


def rotate(app):
    first = app.commit(app.call("/api/sample")["first"])
    before = app.status()
    flushed = app.job("flush")
    empty = app.job("flush")
    after = app.status()
    require(before["wal_bytes"] > 0 and after["wal_bytes"] == 0 and
            after["covered"] == first["sequence"] and empty["result"]["written"] == 0,
            "WAL 换代或空落盘事实不一致")
    return {"before_wal": before["wal_bytes"], "after_wal": after["wal_bytes"],
            "flushed": flushed["result"], "empty": empty["result"], "rows": app.scan()["rows"]}


def release_view(app):
    tokens = [app.call("/api/views", {})["view"] for _ in range(16)]
    rejected = app.call("/api/views", {}, expected=429)
    app.call(f"/api/views/{tokens[0]}", method="DELETE")
    app.call(f"/api/scan?view={tokens[0]}", expected=410)
    replacement = app.call("/api/views", {})
    require(replacement["view"] not in tokens and len(app.status()["views"]) == 16,
            "固定视图额度或标识错误")
    return {"rejection": rejected, "replacement": replacement, "capacity": 16}


def diff_review(app):
    app.commit([{"key": "handover/a1", "value": "原值甲"},
                {"key": "handover/a2", "value": "原值乙"},
                {"key": "handover/a3", "value": "未动丙"}])
    left = app.call("/api/views", {})["view"]
    app.commit([{"key": "handover/a1", "value": "改写甲"}])
    app.commit([{"key": "handover/a1", "value": "原值甲"}])  # 同值写回，序号前进
    app.commit([{"key": "handover/a2", "delete": True}])
    app.commit([{"key": "handover/a4", "value": "新增丁"}])
    right = app.call("/api/views", {})["view"]

    def collect(l, r, limit=2):
        rows, after = [], None
        while True:
            query = {"left": l, "right": r, "limit": limit}
            if after:
                query["after"] = after
            page = app.call("/api/diff?" + urlencode(query))
            rows.extend(page["rows"])
            after = page["next_after"]
            if not after:
                return rows, page["counts"]

    rows, counts = collect(left, right)
    by_key = {row["key"]: row for row in rows}
    require(counts == {"added": 1, "deleted": 1, "revised": 1, "all": 3},
            f"差异分类计数错误：{counts}")
    require(set(by_key) == {"handover/a1", "handover/a2", "handover/a4"},
            "差异键集合错误")
    rewritten = by_key["handover/a1"]
    require(rewritten["kind"] == "revised"
            and rewritten["left"]["value"] == rewritten["right"]["value"] == "原值甲"
            and rewritten["left"]["sequence"] != rewritten["right"]["sequence"],
            "同值写回必须按修订列出并带出两侧修订")
    require(by_key["handover/a2"]["kind"] == "deleted"
            and by_key["handover/a2"]["right"] is None
            and by_key["handover/a4"]["kind"] == "added"
            and by_key["handover/a4"]["left"] is None,
            "新增/删除方向与两侧记录错误")

    swapped, swapped_counts = collect(right, left)
    swapped_map = {row["key"]: row for row in swapped}
    require(swapped_map["handover/a2"]["kind"] == "added"
            and swapped_map["handover/a4"]["kind"] == "deleted"
            and swapped_map["handover/a1"]["kind"] == "revised"
            and swapped_map["handover/a1"]["left"]["sequence"]
            == by_key["handover/a1"]["right"]["sequence"],
            "调换两侧后新增删除应互换、修订两侧互换")

    first = app.call(f"/api/diff?left={left}&right={right}&limit=1")
    cursor = first["next_after"]
    app.commit([{"key": "handover/a3", "value": "归并前更新"}])
    app.job("compact")
    rest = []
    after = cursor
    while after:
        page = app.call("/api/diff?" + urlencode(
            {"left": left, "right": right, "limit": 1, "after": after}))
        rest.extend(page["rows"])
        after = page["next_after"]
    continued = first["rows"] + rest
    require({row["key"] for row in continued} == set(by_key),
            "提交与归并后续页仍须属于原来的一对读点")

    dead_left = app.call("/api/views", {})["view"]
    alive_right = app.call("/api/views", {})["view"]
    app.call(f"/api/views/{dead_left}", method="DELETE")
    error = app.call(f"/api/diff?left={dead_left}&right={alive_right}", expected=410)
    require(error.get("side") == "left" and "左" in error.get("message", ""),
            f"左侧视图失效须明确标明：{error}")

    session = app.call("/api/diffs", {"left": left, "right": right})
    sid = session["diff"]
    session_page = app.call(f"/api/diffs/{sid}?limit=2")
    require(len(session_page["rows"]) == 2 and session_page["counts"]["all"] == 3,
            "差异会话分页结果错误")
    app.call(f"/api/diffs/{sid}", method="DELETE")
    app.call(f"/api/diffs/{sid}", expected=404)
    return {"rows": rows, "counts": counts, "swapped": swapped, "session": sid}


FLOWS = {"atomic-commit": atomic_commit, "stable-scan": stable_scan,
         "online-maintenance": maintenance, "wal-rotate": rotate,
         "view-release": release_view, "diff-review": diff_review}
for sample_case in ("clean", "killed", "torn-tail", "reordered", "short-run"):
    FLOWS[sample_case] = lambda app, case=sample_case: recovery(app, (case,))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workflow", choices=FLOWS)
    with TemporaryDirectory(prefix="gw-walkthrough-") as root, server(root) as app:
        result = FLOWS[parser.parse_args().workflow](app)
        print(json.dumps(result, ensure_ascii=False, indent=2))
