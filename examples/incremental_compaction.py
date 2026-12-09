"""分轮增量归并值班演示（真实文件、真实 HTTP 服务、真实停服重开）。

场景：
* 一个卷连续落盘八次，八个原始段之间存在同名键覆盖与较新的删除；
* 值班人每个维护窗口只推进一轮，每轮最多纳入 2 个尚未处理的原始段；
* 较新删除所在段先完成归并，携带更旧值的段后推进，核对旧值永不复活；
* 看到进度已持久确认且至少还有 4 个原始段待处理时，提交一批同名更新和删除，
  收到回执后先与维护前固定的视图比对；
* 用同一卷退出并重开，核对确认过的轮次和写入仍可查询，再固定新视图继续推进；
* 八个原始段最终合成一份结果，归并期间确认的写入按其修订保持可见。

用法：python3 examples/incremental_compaction.py
"""
import json
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]

# 八个原始段的内容（每段一次批次 + 一次落盘）。同名键跨段覆盖；gamma 的较新
# 删除位于 r07（序号 7），而携带其更旧值的 r05（序号 5）要到最后一轮才处理。
SEGMENTS = [
    {"alpha": "r01-alpha-v1", "beta": "r01-beta-v1", "gamma": "r01-gamma-v1", "s1": "r01-s1"},
    {"alpha": "r02-alpha-v2", "delta": "r02-delta-v1", "s2": "r02-s2"},
    {"beta": "r03-beta-v2", "epsilon": "r03-epsilon-v1", "s3": "r03-s3"},
    {"alpha": "r04-alpha-v3", "zeta": "r04-zeta-v1", "s4": "r04-s4"},
    {"gamma": "r05-gamma-old", "eta": "r05-eta-v1", "s5": "r05-s5"},      # gamma 更旧值，后处理
    {"beta": "r06-beta-v3", "theta": "r06-theta-v1", "s6": "r06-s6"},
    {"gamma": None, "iota": "r07-iota-v1", "s7": "r07-s7"},               # gamma 较新删除（墓碑）
    {"alpha": "r08-alpha-v4", "kappa": "r08-kappa-v1", "s8": "r08-s8"},
]
DELETED = "gamma"
OVERWRITTEN = ("alpha", "beta")
UNIQUE = [f"s{i}" for i in range(1, 9)]
ALL_KEYS = set(SEGMENTS[0]) | {"delta", "epsilon", "zeta", "eta", "theta", "iota", "kappa"}


class Client:
    def __init__(self, address):
        self.address = address

    def call(self, endpoint, data=None, *, expected=200, method=None):
        raw = json.dumps(data).encode() if data is not None else None
        request = Request(self.address + endpoint, raw,
                          {"Content-Type": "application/json"}, method=method)
        try:
            with urlopen(request, timeout=15) as result:
                status, payload = result.status, result.read()
        except HTTPError as err:
            with err:
                status, payload = err.code, err.read()
        allowed = expected if isinstance(expected, tuple) else (expected,)
        if status not in allowed:
            raise RuntimeError(f"{endpoint}: [{status}] {payload.decode()}")
        return json.loads(payload)

    def commit(self, changes, expected=200):
        return self.call("/api/commit", {"changes": changes}, expected=expected)

    def scan_map(self, **params):
        page = self.call("/api/scan" + _query(params))
        rows = page["rows"]
        while page["next_after"]:
            params = {**params, "after": page["next_after"]}
            page = self.call("/api/scan" + _query(params))
            rows.extend(page["rows"])
        return {row["key"]: row for row in rows}, (rows and page["sequence"])

    def status(self):
        return self.call("/api/volume")

    def pin(self):
        return self.call("/api/views", {})

    def maintenance(self, kind, extra=None):
        payload = {"kind": kind}
        if extra:
            payload.update(extra)
        started = self.call("/api/maintenance", payload)
        deadline = monotonic() + 15
        while monotonic() < deadline:
            job = self.status()["job"]
            if job["id"] != started["id"] or job["state"] == "failed":
                raise RuntimeError(f"维护作业失败：{job}")
            if job["state"] == "complete":
                return job
            sleep(0.008)
        raise TimeoutError("等待维护作业完成超时")


def _query(params):
    from urllib.parse import urlencode
    return "?" + urlencode(params) if params else ""


def _changes(mapping):
    return [{"key": key, "delete": True} if value is None else
            {"key": key, "value": value} for key, value in mapping.items()]


def start_server(root):
    proc = subprocess.Popen(
        [sys.executable, "-m", "gravelwake", "--port", "0", "--data", str(root)],
        cwd=ROOT, stdout=subprocess.PIPE, text=True)
    line = proc.stdout.readline()
    if "http://" not in line:
        raise RuntimeError(f"工作台未启动：{line}")
    return proc, Client(line.split()[1])


def stop_server(proc):
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def main():
    log = []

    def note(stage, **fields):
        entry = {"stage": stage, **fields}
        log.append(entry)
        print(f"[{stage}] " + json.dumps(fields, ensure_ascii=False))

    with TemporaryDirectory(prefix="gw-handoff-") as directory:
        root = Path(directory)

        # -- 班次 1：连续落盘八次 ---------------------------------------
        proc, app = start_server(root)
        try:
            run_names = []
            for index, mapping in enumerate(SEGMENTS, start=1):
                receipt = app.commit(_changes(mapping))
                job = app.maintenance("flush")
                require(job["result"]["written"] == len(mapping), "落盘记录数不符")
                run_names.append(app.status()["runs"][-1]["name"])
            note("eight-flushes", head=app.status()["head"], runs=run_names)

            latest_before, _ = app.scan_map()
            require(DELETED not in latest_before, "删除键在归并前仍可见")
            require(latest_before["alpha"]["value"] == "r08-alpha-v4", "alpha 最新值不符")
            require(latest_before["beta"]["value"] == "r06-beta-v3", "beta 最新值不符")

            # 维护开始前固定视图，作为后续“后来写入不改变旧图像”的基准。
            baseline = app.pin()
            baseline_rows, baseline_seq = app.scan_map(view=baseline["view"], limit=200)
            note("baseline-view-pinned", view=baseline["view"], sequence=baseline_seq,
                 keys=sorted(baseline_rows))

            start = app.maintenance("compact-start", {"limit": 2})["result"]
            require(start["limit"] == 2 and start["pending"] == 8, "归并计划起点不符")
            note("plan-started", **{k: start[k] for k in ("limit", "pending", "generation")})

            # 轮次安排：含较新删除的 r07 第一轮就纳入；携带旧 gamma 的 r05 最后才处理。
            order = [
                [run_names[0], run_names[6]],          # r01 + r07（墓碑先进入中间结果）
                [run_names[1], run_names[2]],          # r02 + r03
            ]
            round_results = []
            for picks in order:
                job = app.maintenance("compact-step", {"runs": picks})
                result = job["result"]
                round_results.append(result)
                visible, _ = app.scan_map()
                require(DELETED not in visible, f"第 {result['round']} 轮后被删除的旧值复活")
                plan = app.status()["compaction"]
                require(plan["processed"][-2:] == picks and plan["pending_count"] >= 4,
                        "持久进度与待处理数不符")
                note(f"round-{result['round']}-confirmed",
                     processed=result["processed"], final_round=result["final_round"],
                     pending=plan["pending_count"], metrics=result["metrics"])

            # 进度已确认且还有 4 个原始段待处理：插入一批同名更新和删除。
            status = app.status()
            require(status["compaction"]["pending_count"] == 4, "插入写入的时机条件不成立")
            mid_changes = [
                {"key": "alpha", "value": "mid-alpha-revision"},
                {"key": "delta", "delete": True},
                {"key": "s2", "value": "mid-s2-revision"},
                {"key": "lambda", "value": "mid-lambda-new", "if_seq": 0},
            ]
            receipts = []
            for change in mid_changes:
                receipts.append(app.commit([change]))
            note("mid-maintenance-writes-acked",
                 sequences=[item["sequence"] for item in receipts])

            latest_now, latest_seq = app.scan_map()
            baseline_again, _ = app.scan_map(view=baseline["view"], limit=200)
            require(baseline_again == baseline_rows, "维护前固定视图被后续写入改变")
            require(latest_now["alpha"]["value"] == "mid-alpha-revision", "新 alpha 修订不可见")
            require("delta" not in latest_now, "新删除未生效")
            require(latest_now["s2"]["value"] == "mid-s2-revision", "s2 新修订不可见")
            require(latest_now["lambda"]["value"] == "mid-lambda-new", "新键不可见")
            require(latest_seq > baseline_seq, "最新视图序号应前进")
            note("latest-vs-baseline", baseline_sequence=baseline_seq,
                 latest_sequence=latest_seq,
                 latest_keys=sorted(latest_now), baseline_unchanged=True)

            # 再推进一轮，期间写入必须按修订继续可见，旧 gamma 仍不得复活。
            job = app.maintenance("compact-step", {"runs": [run_names[3], run_names[5]]})
            note(f"round-{job['result']['round']}-confirmed",
                 processed=job["result"]["processed"],
                 pending=app.status()["compaction"]["pending_count"],
                 metrics=job["result"]["metrics"])
            visible, _ = app.scan_map()
            require(DELETED not in visible, "归并中途旧删除失效")
            require(visible["alpha"]["value"] == "mid-alpha-revision", "前台修订被归并覆盖")
            require("delta" not in visible and visible["lambda"]["value"] == "mid-lambda-new",
                    "维护期间写入在归并后丢失")

            handoff = {
                "head": app.status()["head"],
                "generation": app.status()["generation"],
                "plan": app.status()["compaction"],
                "recovery": app.status()["recovery"],
            }
            note("handoff-before-stop", **handoff)
        finally:
            stop_server(proc)

        # -- 班次 2：接班人用同一卷重开，核对交接后继续推进 ----------------
        proc, app = start_server(root)
        try:
            status = app.status()
            note("reopened", head=status["head"], generation=status["generation"],
                 recovery=status["recovery"], compaction=status["compaction"])
            require(status["head"] == handoff["head"], "重开后确认序号丢失")
            require(status["compaction"] is not None
                    and status["compaction"]["rounds"] == handoff["plan"]["rounds"]
                    and status["compaction"]["processed"] == handoff["plan"]["processed"],
                    "重开后归并轮次进度无法接续")
            visible, _ = app.scan_map()
            require(DELETED not in visible, "重开后旧值复活")
            require(visible["alpha"]["value"] == "mid-alpha-revision"
                    and visible["lambda"]["value"] == "mid-lambda-new",
                    "重开后维护期间的写入丢失")
            for sequence in [item["sequence"] for item in receipts]:
                require(sequence <= status["head"], "重开后维护期回执序号缺失")
            require(status["recovery"]["mount_ms"] >= 0, "缺少打开装载计量")

            fresh_view = app.pin()
            fresh_rows, fresh_seq = app.scan_map(view=fresh_view["view"], limit=200)
            note("new-fixed-view-after-reopen", view=fresh_view["view"], sequence=fresh_seq)

            # 旧视图标识随进程退出失效（固定视图为服务内资源）。
            stale = app.call(f"/api/scan?view={baseline['view']}", expected=410)
            note("old-view-expired-after-restart", response=stale)

            # 继续推进：r05（携带更旧 gamma）此时才纳入，墓碑必须仍压住它。
            # 维护期间的写入已在第 3 轮开始时落盘成第 9 个段，因此这里共需两轮收尾。
            job = app.maintenance("compact-step", {"runs": [run_names[4], run_names[7]]})
            result = job["result"]
            require(not result["final_round"], "存在维护期段时不应提前收尾")
            require(run_names[4] in result["processed"], "携带旧值的段未按安排在最后纳入")
            note(f"round-{result['round']}-confirmed",
                 processed=result["processed"], final_round=False,
                 pending=app.status()["compaction"]["pending_count"],
                 metrics=result["metrics"])
            visible, _ = app.scan_map()
            require(DELETED not in visible, "旧值段纳入后被删除的键复活")

            # 最后一轮：只剩维护期写入形成的段，合并后可剔除全部墓碑并清除计划。
            job = app.maintenance("compact-step")
            result = job["result"]
            require(result["final_round"] and result["plan_cleared"], "最后一轮未收尾")
            require(result["metrics"]["tombstones_dropped"] is True, "收尾轮未剔除墓碑")
            note("final-round-confirmed", processed=result["processed"],
                 metrics=result["metrics"], generation=result["generation"])
            status = app.status()
            require(status["compaction"] is None, "完成后计划未清除")
            require(len(status["runs"]) == 1, "全部段未合成一份结果")

            final_rows, final_seq = app.scan_map(limit=200)
            fixed_after, _ = app.scan_map(view=fresh_view["view"], limit=200)
            require(DELETED not in final_rows, "最终结果中删除键复活")
            require("delta" not in final_rows, "最终结果中新删除丢失")
            for key in UNIQUE:
                require(key in final_rows, f"独有键 {key} 丢失")
            require(final_rows["alpha"]["value"] == "mid-alpha-revision", "最终 alpha 修订错误")
            require(final_rows["beta"]["value"] == "r06-beta-v3", "最终 beta 值错误")
            require(final_rows["lambda"]["value"] == "mid-lambda-new", "维护期新键丢失")
            require(fixed_after == fresh_rows, "重开后固定的视图在继续归并后被改变")
            note("final-result", sequence=final_seq, run=status["runs"][0],
                 keys=sorted(final_rows), fixed_view_preserved=True)
        finally:
            stop_server(proc)

        # -- 第三次打开：终态在又一次重启后仍然成立 -----------------------
        proc, app = start_server(root)
        try:
            status = app.status()
            final_rows, _ = app.scan_map(limit=200)
            require(status["compaction"] is None and len(status["runs"]) == 1,
                    "重启后终态段集变化")
            require(DELETED not in final_rows and "delta" not in final_rows
                    and final_rows["alpha"]["value"] == "mid-alpha-revision",
                    "重启后最终合成结果变化")
            note("verified-after-second-reopen", head=status["head"],
                 run=status["runs"][0]["name"], key_count=len(final_rows),
                 recovery=status["recovery"])
        finally:
            stop_server(proc)

    summary = {
        "rounds": [entry for entry in log if entry["stage"].startswith("round-")],
        "metrics_note": "每轮 metrics 分别计量重用中间段与新纳入原始段的记录数、字节和耗时；"
                        "打开卷的装载耗时见各 recovery.mount_ms。",
    }
    print("\n=== 演示结论 ===")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print("全部断言通过：分轮归并可持久交接，旧值轮间不复活，维护期写入按修订保持可见。")


if __name__ == "__main__":
    main()
