"""Run a bounded workbench workflow against an isolated HTTP volume."""
import argparse
import json
import os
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
sys.path.insert(0, str(ROOT))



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

    def erase(self, lower, upper, expected=200):
        return self.call("/api/erase", {"lower": lower, "upper": upper}, expected=expected)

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


class Bench:
    """One isolated volume that a flow may stop and reopen between servers."""

    def __init__(self, root):
        self.root = Path(root)
        self.app = None
        self._live = None

    def start(self):
        self._live = server(self.root)
        self.app = self._live.__enter__()
        return self

    def stop(self):
        if self._live is not None:
            self._live.__exit__(None, None, None)
            self._live = None
            self.app = None

    def restart(self):
        self.stop()
        return self.start()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.stop()

    def __getattr__(self, name):
        return getattr(self.app, name)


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


def durable_bytes(root):
    return sum(os.path.getsize(os.path.join(root, name)) for name in os.listdir(root))


def range_erase(app, root):
    prefix = "corridor/"
    # 2,000 keys of exactly 24 ASCII characters sharing one prefix.
    keys = [f"{prefix}k{index:014d}" for index in range(2000)]
    require(all(len(name) == 24 and name.startswith(prefix) for name in keys),
            "验证键不是同一前缀下的二十四字符 ASCII 键")
    lower, upper = keys[0], keys[1000]
    for start in range(0, len(keys), 250):
        app.commit([{"key": name, "value": "payload"} for name in keys[start:start + 250]])
    flushed = app.job("flush")
    require(flushed["result"]["written"] == 2000, "验证数据没有完整进入不可变段")
    head = app.status()["head"]
    baseline = durable_bytes(root)
    pinned = app.call("/api/views", {})["view"]
    before = app.scan(lower=lower, upper=upper, limit=200)
    require([row["key"] for row in before["rows"]][:1] == [lower] and
            before["next_after"] == keys[199], "清理前可见范围不正确")
    erase = app.erase(lower, upper)
    require(erase["removed"] == 1000 and erase["sequence"] == head + 1,
            "区间清理未返回实际可见键数或序号")
    require(app.scan(lower=lower, upper=upper)["rows"] == [], "确认后区间内仍有可见键")
    require([row["key"] for row in app.scan(lower=keys[1000],
                                             upper=keys[1001])["rows"]] == [keys[1000]],
            "右端点的键没有保留")
    fixed = app.scan(view=pinned, lower=keys[499], upper=keys[503])
    require([row["key"] for row in fixed["rows"]] == keys[499:503],
            "旧固定视图翻页时看不到当初的数据")
    after_erase = durable_bytes(root)
    marker = app.job("flush")
    after_marker = durable_bytes(root)
    app.commit([{"key": keys[500], "value": "revived"}])
    require([row["key"] for row in app.scan(lower=keys[500],
                                             upper=keys[501])["rows"]] == [keys[500]],
            "确认后重新写入的同名键不可用")
    compact = app.job("compact")
    require(compact["result"]["output_runs"] == 1, "归并没有把区间内旧修订剔除")
    require(len(app.scan(view=pinned, lower=keys[0], upper=keys[200],
                         limit=200)["rows"]) == 200, "归并后旧固定视图丢失历史数据")
    rejected = app.erase(keys[1500], keys[1500], expected=400)
    require(rejected["message"] == "起始键须小于结束键", "两端相等未被拒绝")
    require(app.status()["head"] == erase["sequence"] + 1, "被拒清理仍消耗了序号")
    require([row["key"] for row in app.scan(lower=keys[1500],
                                             upper=keys[1501])["rows"]] == [keys[1500]],
            "被拒清理改动了卷")
    # Durable space newly occupied by the cleanup: the marker frame, then the
    # catalog entry that carries the same bounds across a restart. Extra space
    # beyond the pre-cleanup volume must stay within the 32 KiB budget.
    footprint = max(after_erase - baseline, after_marker - baseline, 0)
    require(erase["wal_bytes"] <= 32 * 1024 and footprint <= 32 * 1024,
            "清理占用的持久空间超过 32 KiB")
    compacted = durable_bytes(root)
    require(compacted <= baseline + 32 * 1024, "清理后的体积超出预算")
    return {"erase": erase, "flush": flushed["result"], "marker_flush": marker["result"],
            "compact": compact["result"], "fixed": fixed["rows"], "rejected": rejected,
            "head": app.status()["head"], "footprint": footprint, "compacted_bytes": compacted}


def range_interleave(app):
    lower, upper = "trace/j00", "trace/j40"
    app.commit([{"key": f"trace/j{index:02d}", "value": "old"} for index in range(64)])
    pin = app.call("/api/views", {})["view"]
    erase = app.erase(lower, upper)
    receipt = app.commit([{"key": "trace/j20", "value": "after"}])
    require(erase["removed"] == 40 and erase["sequence"] + 1 == receipt["sequence"],
            "清理与区间内写入的确认顺序错误")
    require([row["key"] for row in app.scan(lower=lower, upper=upper,
                                             limit=200)["rows"]] == ["trace/j20"],
            "区间内只应保留确认后的键")
    require([row["key"] for row in app.scan(view=pin, lower=lower, upper=upper,
                                             limit=200)["rows"]] ==
            [f"trace/j{index:02d}" for index in range(40)], "旧固定视图未保留确认前的数据")
    app.job("compact")
    require([row["key"] for row in app.scan(lower=lower, upper=upper,
                                             limit=200)["rows"]] == ["trace/j20"],
            "归并复活了被清理的键")
    require([row["key"] for row in app.scan(view=pin, lower=lower, upper=upper,
                                             limit=200)["rows"]] ==
            [f"trace/j{index:02d}" for index in range(40)], "归并后旧固定视图丢失历史数据")
    return {"erase": erase, "receipt": receipt}


def range_restart(app):
    lower, upper = "trace/j00", "trace/j40"
    app.commit([{"key": f"trace/j{index:02d}", "value": "old"} for index in range(64)])
    pin = app.call("/api/views", {})["view"]
    first = app.erase(lower, upper)
    receipt = app.commit([{"key": "trace/j20", "value": "after"}])
    app.job("compact")
    second = app.erase("trace/j55", "trace/j60")
    late = app.commit([{"key": "trace/j57", "value": "late"}])
    order = [first["sequence"], receipt["sequence"], second["sequence"], late["sequence"]]
    require(order == sorted(order) and first["removed"] == 40 and second["removed"] == 5,
            "交错清理的确认序号不单调")
    require([row["key"] for row in app.scan(view=pin, lower=lower, upper=upper,
                                             limit=200)["rows"]] ==
            [f"trace/j{index:02d}" for index in range(40)], "确认前的固定视图已改变")
    expected = (["trace/j20"] + [f"trace/j{index:02d}" for index in range(40, 55)] +
                ["trace/j57"] + [f"trace/j{index:02d}" for index in range(60, 64)])
    seen = []
    app.stop()
    for _ in range(2):
        app.start()
        latest = app.scan(lower="trace/j00", upper="trace/j99", limit=200)["rows"]
        seen.append([row["key"] for row in latest])
        require(seen[-1] == expected, "重启后的最新结果与确认顺序不符")
    require(seen[0] == seen[1], "两次重启的结果不一致")
    return {"order": order, "latest": seen[-1]}


def range_race(app):
    lower, upper = "trace/r00", "trace/r40"
    app.commit([{"key": f"trace/r{index:02d}", "value": "old"} for index in range(64)])
    pinned = app.call("/api/views", {})["view"]
    targets = ["trace/r05", "trace/r18", "trace/r22", "trace/r31"]
    with ThreadPoolExecutor(max_workers=5) as clients:
        racing = [clients.submit(app.erase, lower, upper)]
        racing += [clients.submit(app.commit, [{"key": name, "value": "new"}])
                   for name in targets]
        erase = racing[0].result()
        receipts = [item.result() for item in racing[1:]]
    order = {receipt["sequence"]: target for target, receipt in zip(targets, receipts)}
    visible = sorted(target for target, receipt in zip(targets, receipts)
                     if receipt["sequence"] > erase["sequence"])
    require(len(order) == len(targets), "并发提交的确认序号重复")
    require([row["key"] for row in app.scan(lower=lower, upper=upper, limit=200)["rows"]] == visible,
            "区间清理未按确认序号隐藏并发写入")
    require([row["key"] for row in app.scan(view=pinned, lower=lower, upper=upper, limit=200)["rows"]] ==
            [f"trace/r{index:02d}" for index in range(40)], "并发清理改变了旧固定视图")
    app.job("compact")
    require([row["key"] for row in app.scan(lower=lower, upper=upper, limit=200)["rows"]] == visible,
            "归并后的最新结果与确认顺序不符")
    seen = []
    app.stop()
    for _ in range(2):
        app.start()
        seen.append([row["key"] for row in app.scan(lower="trace/r00", upper="trace/r99",
                                                    limit=200)["rows"]])
    require(seen[0] == seen[1] == visible + [f"trace/r{index:02d}" for index in range(40, 64)],
            "两次重启后的最新结果与并发确认顺序不符")
    return {"erase": erase, "receipts": receipts, "visible": visible}


FLOWS = {"atomic-commit": atomic_commit, "stable-scan": stable_scan,
         "online-maintenance": maintenance, "wal-rotate": rotate, "view-release": release_view,
         "range-erase": range_erase, "range-interleave": range_interleave,
         "range-restart": range_restart, "range-race": range_race}


for sample_case in ("clean", "killed", "torn-tail", "reordered", "short-run"):
    FLOWS[sample_case] = lambda app, case=sample_case: recovery(app, (case,))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workflow", choices=FLOWS)
    arguments = parser.parse_args()
    with TemporaryDirectory(prefix="gw-walkthrough-") as root, Bench(root) as bench:
        bench.start()
        result = (FLOWS[arguments.workflow](bench, root)
                  if arguments.workflow == "range-erase" else FLOWS[arguments.workflow](bench))
        print(json.dumps(result, ensure_ascii=False, indent=2))
