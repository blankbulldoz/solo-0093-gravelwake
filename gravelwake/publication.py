"""Regression matrix for the three publication windows of flush and compact.

Every sample builds its own temporary volume from scratch:

* ``flush`` samples commit one batch, flush it into a run, then commit a second
  batch and interrupt the flush that publishes the active layer.
* ``compact`` samples commit two batches and flush each into its own run, so the
  merge starts on a volume with an empty active layer and at least two runs.

Before the maintenance job starts, the child reports the acknowledged receipt
and the expected visible key order, values and revisions through its stdout pipe.
The parent records those, observes the child's exact checkpoint line, checks the
on-disk evidence for that window, and then kills the child with SIGKILL.  Two
fresh processes reopen the volume and are checked against the record.

Failures are classified so the three requested cases are distinguishable:

``window``    the child did not stop where declared, or the disk does not show
              the evidence that window requires (the target was not hit);
``lost``      an acknowledged revision is missing on the first reopen;
``diverged``  the second reopen does not match the first (no convergence).

``harness`` marks an infrastructure problem in the check itself (for example a
subprocess that could not start), never one of the three product outcomes.
"""
import selectors
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import BoundedSemaphore
from time import monotonic

from .catalog import Catalog
from .encoding import decode

PROJECT = Path(__file__).resolve().parent.parent
KINDS = ("flush", "compact")
WINDOWS = ("written", "published", "retired")
LAYERS = {"flush": 2, "compact": 3}
BUDGET_MS = 20_000
_ADMISSION = BoundedSemaphore(1)


class SampleFailure(RuntimeError):
    def __init__(self, failure, detail):
        super().__init__(f"[{failure}] {detail}")
        self.failure = failure
        self.detail = detail


class _Lines:
    """Read newline-terminated JSON reports from a child's stdout."""

    def __init__(self, proc):
        self.proc = proc
        self.buffer = b""

    def one(self, timeout=15):
        while b"\n" not in self.buffer:
            with selectors.DefaultSelector() as wait:
                wait.register(self.proc.stdout, selectors.EVENT_READ)
                if not wait.select(timeout=timeout):
                    raise SampleFailure("window", "演练子进程未产生输出")
            chunk = self.proc.stdout.read1(1 << 16)
            if not chunk:
                raise SampleFailure("window", "演练子进程提前退出")
            self.buffer += chunk
        line, _, self.buffer = self.buffer.partition(b"\n")
        return decode(line)


def _worker(mode, root, *extra):
    return [sys.executable, "-m", "gravelwake.rehearsal_worker", mode, str(root), *extra]


def _names(root):
    return {path.name for path in root.iterdir() if path.is_file()}


def _catalog(root):
    try:
        return Catalog.load(root)
    except Exception:
        return None


def _live(catalog):
    return {catalog.log, *(ref.name for ref in catalog.runs)}


def _facts(catalog):
    return {"generation": catalog.generation, "covered": catalog.covered,
            "log": catalog.log, "runs": [ref.name for ref in catalog.runs]}


def _start(root, kind, window, layers):
    target = f"{kind}:{window}"
    proc = subprocess.Popen(_worker("crash", root, target, str(layers)),
                            cwd=PROJECT, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    lines = _Lines(proc)
    try:
        armed = lines.one()
    except BaseException:
        proc.kill()
        proc.wait()
        raise
    if armed.get("phase") != "armed":
        proc.kill()
        proc.wait()
        raise SampleFailure("window", f"演练预置失败：{armed}")
    return proc, lines, armed, target


def _stop_at_window(proc, lines, target):
    """Wait for the exact window, then prove the child really died by SIGKILL."""
    hit = lines.one()
    proc.kill()
    proc.communicate(timeout=5)
    if proc.returncode != -9:
        raise SampleFailure("window", f"子进程未以 SIGKILL 结束：{proc.returncode}")
    if hit.get("phase") != "checkpoint" or hit.get("kind") != target.split(":", 1)[0] \
            or hit.get("window") != target.split(":", 1)[1]:
        raise SampleFailure("window", f"落点 {hit} 不是声明的 {target}")
    return hit


def _baseline_check(base, kind):
    if kind == "compact":
        if base["active_count"] != 0:
            raise SampleFailure("window", "归并样本启动时内存层非空")
        if len(base["runs"]) < 2:
            raise SampleFailure("window", "归并样本启动时少于两段")
    elif base["active_count"] == 0:
        raise SampleFailure("window", "落盘样本没有待落盘的内存层")


def _window_evidence(root, base, kind, window, hit):
    """Prove from the disk that the reported window really is the one on disk."""
    names = _names(root)
    catalog = _catalog(root)
    if catalog is None:
        raise SampleFailure("window", "故障时清单不可读")
    base_live = {base["log"], *{run["name"] for run in base["runs"]}}
    old_log = base["log"]
    old_runs = {run["name"] for run in base["runs"]}
    expected = (base["generation"], base_live) if window == "written" else (
        hit["generation"], {hit["log"], *hit["runs"]})
    if (catalog.generation, _live(catalog)) != expected:
        raise SampleFailure("window", "磁盘清单与声明的窗口不一致")
    if window == "written":
        if kind == "flush":
            if hit["run"] not in names or hit["log"] not in names:
                raise SampleFailure("window", "新段或空 WAL 未落盘")
            if hit["run"] in {run["name"] for run in base["runs"]}:
                raise SampleFailure("window", "落盘产物与旧段同名")
        elif not set(hit["runs"]) <= names:
            raise SampleFailure("window", "合并产物未完整落盘")
        if old_log not in names or not old_runs <= names:
            raise SampleFailure("window", "旧文件在发布前已被回收")
    elif window == "published":
        if not {hit["log"], *hit["runs"]} <= names:
            raise SampleFailure("window", "新清单引用文件并非都在盘面")
        if old_log not in names or not old_runs <= names:
            raise SampleFailure("window", "旧文件未保留到目录同步之后")
        if kind == "compact" and set(base["runs_names"]) & set(hit["runs"]):
            raise SampleFailure("window", "旧输入段仍被新清单选中")
    else:
        live = {hit["log"], *hit["runs"]}
        if not live <= names:
            raise SampleFailure("window", "回收后清单引用文件缺失")
        if hit.get("retired") and set(hit["retired"]) & names:
            raise SampleFailure("window", "报告的已回收文件仍在盘面")
        if set(hit.get("superseded") or []) & names:
            raise SampleFailure("window", "本应回收的文件在目录同步后仍在盘面")
    return names


def _leftovers(names, live, catalog_at_fault):
    return names - live - {"writer.lock"} - {catalog_at_fault}


def _snapshot(reopen, root):
    if reopen["state"] != "opened":
        return {"state": "refused", "code": reopen.get("code"), "message": reopen.get("message")}
    rows = [(row["key"], row["sequence"], row["value"]) for row in reopen["full"]["rows"]]
    status = reopen["status"]
    catalog = _catalog(root)
    return {"state": "opened", "rows": rows, "head": status["head"],
            "covered": status["covered"], "tail_bytes": reopen["recovery"]["tail_bytes"],
            "generation": catalog.generation if catalog else None,
            "references": sorted(_live(catalog)) if catalog else None,
            "cleanup": sorted(reopen["recovery"]["reclaimed"])}


def _inspect(root):
    start = monotonic()
    result = subprocess.run(_worker("inspect", root), cwd=PROJECT, check=False,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=15)
    if result.returncode != 0:
        raise SampleFailure("harness", f"检查进程退出 {result.returncode}")
    return {**decode(result.stdout), "elapsed_ms": round((monotonic() - start) * 1000, 2)}


def _first_reopen_check(snapshot, receipt, expected, window, base, live):
    if snapshot["state"] != "opened":
        raise SampleFailure("lost", f"首次重开被拒：{snapshot.get('code')} {snapshot.get('message')}")
    if snapshot["rows"] != expected:
        raise SampleFailure("lost", "首次重开可见键序、值或修订与确认回执不一致")
    if snapshot["head"] != receipt["sequence"]:
        raise SampleFailure("lost", "首次重开水位低于已确认序号")
    wanted = base["covered"] if window == "written" else receipt["sequence"]
    if snapshot["covered"] != wanted:
        raise SampleFailure("lost", f"首次重开落盘水位 {snapshot['covered']}，预期 {wanted}")
    if snapshot["references"] != sorted(live):
        raise SampleFailure("lost", "首次重开引用的文件与已发布清单不一致")
    if snapshot["tail_bytes"] != 0:
        raise SampleFailure("lost", "首次重开意外截去了未确认尾部")


def run_sample(kind, window, keep=None):
    """Run one isolated flush/compact publication sample and classify failures."""
    started = monotonic()
    directory = None
    root = Path(keep) if keep else None
    if root is None:
        directory = TemporaryDirectory(prefix="gw-publication-")
        root = Path(directory.name)
    try:
        base_proc, lines, armed, target = _start(root, kind, window, LAYERS[kind])
        try:
            hit = _stop_at_window(base_proc, lines, target)
        finally:
            if base_proc.poll() is None:
                base_proc.kill()
                base_proc.wait()
        if hit.get("phase") != "checkpoint" or hit.get("kind") != kind \
                or hit.get("window") != window:
            raise SampleFailure("window", f"落点 {hit} 不是 {target}")
        base = armed["baseline"]
        base["runs_names"] = [run["name"] for run in base["runs"]]
        receipt = armed["receipt"]
        expected = [(row["key"], row["sequence"], row["value"])
                    for row in armed["expected"]["rows"]]
        _baseline_check(base, kind)
        at_fault = _window_evidence(root, base, kind, window, hit)
        live = _live(_catalog(root))
        leftovers = sorted(_leftovers(at_fault, live, "catalog.gwc"))
        if window == "published":
            stale = set(hit.get("superseded") or []) & set(leftovers)
            if not stale:
                raise SampleFailure("window", "故障现场没有可验证的旧文件遗留")
        first = _inspect(root)
        first_view = _snapshot(first, root)
        _first_reopen_check(first_view, receipt, expected, window, base, live)
        if first_view["cleanup"] != leftovers:
            raise SampleFailure("window", "首次重开的遗留清理与故障现场不一致")
        after_first = _names(root)
        if _leftovers(after_first, live, "catalog.gwc"):
            raise SampleFailure("window", "首次重开后仍留有故障遗留文件")
        second = _inspect(root)
        second_view = _snapshot(second, root)
        if second_view.get("cleanup"):
            raise SampleFailure("diverged", "第二次重开仍在清理遗留文件")
        # The two opens must agree on everything except the first-open cleanup,
        # which is exactly the leftover set observed at the fault.
        settled = {**second_view, "cleanup": first_view.get("cleanup")}
        if settled != first_view:
            raise SampleFailure("diverged", "第二次重开的可见结果、水位或引用文件发生漂移")
        return {"kind": kind, "window": window, "layers": LAYERS[kind],
                "checkpoint": {"kind": hit["kind"], "window": hit["window"]},
                "receipt": {"sequence": receipt["sequence"], "count": receipt["count"],
                            "keys": [row["key"] for row in armed["expected"]["rows"]]},
                "expected": [{"key": key, "sequence": sequence, "value": value}
                             for key, sequence, value in expected],
                "catalog_at_fault": _facts(_catalog(root)),
                "leftovers": leftovers,
                "first": {"head": first_view["head"], "covered": first_view["covered"],
                          "references": first_view["references"],
                          "orphan_files": first["recovery"]["orphan_files"],
                          "elapsed_ms": first["elapsed_ms"]},
                "second": {"head": second_view["head"], "covered": second_view["covered"],
                           "references": second_view["references"],
                           "orphan_files": second["recovery"]["orphan_files"],
                           "elapsed_ms": second["elapsed_ms"]},
                "elapsed_ms": round((monotonic() - started) * 1000, 2)}
    except SampleFailure as exc:
        return {"kind": kind, "window": window, "failure": exc.failure,
                "detail": exc.detail, "elapsed_ms": round((monotonic() - started) * 1000, 2)}
    except Exception as exc:  # infrastructure, never a product outcome
        return {"kind": kind, "window": window, "failure": "harness",
                "detail": f"{type(exc).__name__}: {exc}",
                "elapsed_ms": round((monotonic() - started) * 1000, 2)}
    finally:
        if directory is not None:
            directory.cleanup()


def sample_report(item):
    """A compact HTTP-facing view of one sample result."""
    if "failure" in item:
        return {"case": f"{item['kind']}:{item['window']}", "failure": item["failure"],
                "detail": item["detail"], "elapsed_ms": item["elapsed_ms"]}
    return {"case": f"{item['kind']}:{item['window']}", "window_hit": True,
            "sequence": item["receipt"]["sequence"], "head": item["first"]["head"],
            "covered": item["first"]["covered"],
            "references": item["first"]["references"],
            "orphan_first": item["first"]["orphan_files"],
            "orphan_second": item["second"]["orphan_files"],
            "elapsed_ms": item["elapsed_ms"]}


def matrix(cases=None, keep=None, sample_report=None):
    """Run the six independent samples and report per-case classification."""
    if not _ADMISSION.acquire(blocking=False):
        from .errors import RequestError
        raise RequestError("已有发布窗口验证运行中", 429)
    try:
        selected = list(cases or [(kind, window) for kind in KINDS for window in WINDOWS])
        started = monotonic()
        results = [run_sample(kind, window, keep=keep) for kind, window in selected]
        elapsed = round((monotonic() - started) * 1000, 2)
        report = {"case": "publication-windows", "samples": results,
                  "elapsed_ms": elapsed, "budget_ms": BUDGET_MS,
                  "within_budget": elapsed <= BUDGET_MS,
                  "passed": all("failure" not in item for item in results) and elapsed <= BUDGET_MS,
                  "failures": sorted({item["failure"] for item in results
                                      if "failure" in item})}
        if sample_report is not None:
            report["rows"] = [sample_report(item) for item in results]
        return report
    finally:
        _ADMISSION.release()


if __name__ == "__main__":
    from .encoding import encode
    selected = [(kind, window) for kind in KINDS for window in WINDOWS]
    if len(sys.argv) == 2:
        selected = [(sys.argv[1], window) for window in WINDOWS]
    print(encode(matrix(selected)).decode("ascii"))
