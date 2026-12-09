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

    def scan_body(self, **params):
        """Return the raw response body size alongside the decoded page."""
        request = Request(self.address + "/api/scan?" + urlencode(params))
        try:
            with urlopen(request, timeout=15) as result:
                raw = result.read()
        except HTTPError as err:
            with err:
                raise RuntimeError(f"扫描失败：[{err.code}] {err.read().decode()}") from err
        return json.loads(raw), len(raw)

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


def bounded_scan(app):
    """Page a pinned view under a byte budget while writes, deletes and
    compaction happen between pages; the whole range must still match."""
    rows = [{"key": f"band/b{index:03d}", "value": value}
            for index, value in enumerate(
                ['quote " inside', "line\nbreak", "中文：基岩与砾砂", "tab\there",
                 "a" * 300, "长" * 200])]
    for start in range(0, len(rows), 200):
        app.commit(rows[start:start + 200])
    pin = app.call("/api/views", {})["view"]
    bounded = []
    pages = 0
    after = None
    largest = 0
    while True:
        params = {"view": pin, "lower": "band/", "upper": "band0", "limit": 200, "budget": 2048}
        if after is not None:
            params["after"] = after
        page, size = app.scan_body(**params)
        largest = max(largest, size)
        require(size <= 2048, f"响应体 {size} B 超出预算")
        require(len(page["rows"]) <= 200, "行数上限未生效")
        pages += 1
        bounded.extend(page["rows"])
        after = page["next_after"]
        if after is None:
            break
    unpaged = app.scan(view=pin, lower="band/", upper="band0", limit=200)
    require([row["key"] for row in bounded] == [row["key"] for row in unpaged["rows"]],
            "预算翻页漏读或重复")
    require(len(bounded) == len(rows), "预算翻页未覆盖全部记录")

    # Keep the pin while updating, deleting and merging underneath it.
    touched = [row["key"] for row in bounded[:3]]
    app.commit([{"key": touched[0], "value": "替换"},
                {"key": touched[1], "delete": True},
                {"key": touched[2], "value": "另一版"}])
    app.job("compact")
    second = app.scan_body(view=pin, lower="band/", upper="band0", limit=200, budget=2048)
    require([row["key"] for row in second[0]["rows"]] == [row["key"] for row in bounded],
            "更新或归并改变了固定视图")
    require(second[0]["rows"] == bounded, "固定视图内容在翻页后被改写")

    # A single record that cannot fit reports its position for a retry.
    app.commit([{"key": "wide/one", "value": "很" * 500}])
    wide = app.call("/api/views", {})["view"]
    try:
        app.scan_body(view=wide, lower="wide/", upper="wide0", limit=200, budget=64)
    except RuntimeError as error:
        require("budget-exceeded" in str(error) and "wide/one" in str(error),
                "超预算的单条记录没有可识别结果")
    retried, size = app.scan_body(view=wide, lower="wide/", upper="wide0", limit=200, budget=6000)
    require(retried["rows"][0]["key"] == "wide/one" and size <= 6000, "提高预算后未能从同一位置重试")
    plain = app.scan(view=pin, lower="band/", upper="band0", limit=200)
    require(plain["rows"][:len(bounded)] == bounded, "未指定预算的调用受到预算翻页影响")
    return {"pages": pages, "largest_page_bytes": largest, "rows": len(bounded),
            "budget_error": "budget-exceeded", "retried": retried["rows"][0]["key"],
            "unbudgeted_bytes": len(json.dumps(plain, ensure_ascii=False).encode("utf-8"))}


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


FLOWS = {"atomic-commit": atomic_commit, "stable-scan": stable_scan,
         "bounded-scan": bounded_scan,
         "online-maintenance": maintenance, "wal-rotate": rotate, "view-release": release_view}
for sample_case in ("clean", "killed", "torn-tail", "reordered", "short-run"):
    FLOWS[sample_case] = lambda app, case=sample_case: recovery(app, (case,))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workflow", choices=FLOWS)
    with TemporaryDirectory(prefix="gw-walkthrough-") as root, server(root) as app:
        result = FLOWS[parser.parse_args().workflow](app)
        print(json.dumps(result, ensure_ascii=False, indent=2))
