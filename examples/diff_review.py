"""两视图差异逐页核对的真实工作流验证（隔离临时卷 + 真实 HTTP 服务）。

复现交接场景的规模与约束：
  * 2,400 个键，每个值为 4,096 字节 ASCII 记录；
  * 两个固定视图之间恰好改动 24 个键：8 个修订（含把原值改写回来、
    值相同但修订序号变化的键）、8 个删除、8 个新增；
  * 用不同页大小逐页取完整差异，核对分类、两侧值与修订、键序和游标；
  * 读第一批后继续提交并归并，后续页仍属于原来的一对读点；
  * 暂停后释放一侧再续读，错误必须明确指出失效的是哪一侧；
  * 调换两侧后新增与删除互换；
  * 服务进程相对“两个视图都已固定”后的额外峰值 RSS 不超过 12 MiB。

用法： python3 examples/diff_review.py
退出码非 0 表示契约或内存预算未满足。
"""
import json
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
N_KEYS = 2400
VALUE_BYTES = 4096
MEMORY_BUDGET = 12 * 1024 * 1024


class Client:
    def __init__(self, base):
        self.base = base

    def call(self, endpoint, data=None, expected=200, method=None):
        body = json.dumps(data).encode() if data is not None else None
        request = urllib.request.Request(
            self.base + endpoint, body, {"Content-Type": "application/json"},
            method=method)
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                status, payload = response.status, response.read()
        except urllib.error.HTTPError as error:
            status, payload = error.code, error.read()
        parsed = json.loads(payload)
        wanted = expected if isinstance(expected, tuple) else (expected,)
        if status not in wanted:
            raise AssertionError(f"{endpoint}: expected {expected}, got {status}: {payload[:400]!r}")
        return status, parsed

    def get(self, endpoint, expected=200):
        return self.call(endpoint, expected=expected, method="GET")

    def post(self, endpoint, data, expected=200):
        return self.call(endpoint, data, expected=expected, method="POST")

    def delete(self, endpoint, expected=200):
        return self.call(endpoint, expected=expected, method="DELETE")


def base_value(index):
    prefix = f"base-{index:04d}-"
    return prefix + chr(65 + index % 26) * (VALUE_BYTES - len(prefix))


def revised_value(index, round_no):
    prefix = f"rev-{index:04d}-r{round_no}-"
    return prefix + "Z" * (VALUE_BYTES - len(prefix))


def added_value(index):
    prefix = f"new-{index:04d}-"
    return prefix + "Q" * (VALUE_BYTES - len(prefix))


def rss_kib(pid):
    for line in (Path(f"/proc/{pid}/status").read_text().splitlines()):
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    return None


class RssPeak(threading.Thread):
    """以高频采样记录服务进程在差异核对窗口内的 RSS 峰值。"""

    def __init__(self, pid, interval=0.001):
        super().__init__(daemon=True)
        self.pid = pid
        self.interval = interval
        self.peak = 0
        self._stop_event = threading.Event()

    def run(self):
        while not self._stop_event.is_set():
            rss = rss_kib(self.pid)
            if rss:
                self.peak = max(self.peak, rss)
            self._stop_event.wait(self.interval)

    def stop(self):
        self._stop_event.set()
        self.join(timeout=5)


def collect(client, left, right, limit, session=None):
    rows, after, pages = [], None, 0
    while True:
        if session is None:
            query = {"left": left, "right": right, "limit": str(limit)}
            endpoint = "/api/diff"
        else:
            query = {"limit": str(limit)}
            endpoint = f"/api/diffs/{session}"
        if after is not None:
            query["after"] = after
        status, data = client.get(endpoint + "?" + urllib.parse.urlencode(query))
        assert status == 200
        pages += 1
        rows.extend(data["rows"])
        after = data["next_after"]
        if after is None:
            return rows, pages, data


def signature(rows):
    result = {}
    for row in rows:
        result[row["key"]] = (
            row["kind"],
            None if row["left"] is None else (row["left"]["sequence"], row["left"]["value"]),
            None if row["right"] is None else (row["right"]["sequence"], row["right"]["value"]),
        )
    return result


def main():
    failures = []

    def require(condition, message):
        if not condition:
            failures.append(message)
            print(f"  FAIL {message}", flush=True)

    with TemporaryDirectory(prefix="gw-diff-review-") as temporary:
        data_root = Path(temporary) / "volume"
        server = subprocess.Popen(
            [sys.executable, "-m", "gravelwake", "--port", "0",
             "--data", str(data_root)],
            cwd=str(ROOT), stdout=subprocess.PIPE, text=True)
        sampler = None
        try:
            line = server.stdout.readline()
            if "http://" not in line:
                raise RuntimeError(f"服务未启动：{line!r}")
            app = Client(line.split()[1])
            print(f"工作台 {line.split()[1]}（pid {server.pid}）", flush=True)

            # 1) 导入 2,400 条 4,096 字节 ASCII 记录（每批 256 键）。
            keys = [f"k/{i:04d}" for i in range(N_KEYS)]
            for start in range(0, N_KEYS, 256):
                changes = [{"key": key, "value": base_value(int(key[2:]))}
                           for key in keys[start:start + 256]]
                status, ack = app.post("/api/commit", {"changes": changes})
                require(status == 200, f"初始导入批次失败：{ack}")
            _, volume = app.get("/api/volume")
            require(volume["head"] == 10, f"2400 键分 10 批，head 应为 10，实际 {volume['head']}")

            # 2) 固定左侧读点 A。
            _, pin_a = app.post("/api/views", {})
            left = pin_a["view"]
            require(pin_a["sequence"] == 10, "左侧视图序号应为 10")

            # 3) 在两个读点之间改动恰好 24 个键。
            app.post("/api/commit", {"changes": [
                {"key": f"k/{i:04d}", "value": revised_value(i, 1)} for i in range(8)]})
            app.post("/api/commit", {"changes": [
                {"key": "k/0001", "value": base_value(1)}]})  # 改写回原值
            app.post("/api/commit", {"changes": [
                {"key": f"k/{i:04d}", "delete": True} for i in range(100, 108)]})
            app.post("/api/commit", {"changes": [
                {"key": f"k/{i:04d}", "value": added_value(i - 2400)}
                for i in range(2400, 2408)]})
            _, pin_b = app.post("/api/views", {})
            right = pin_b["view"]
            require(pin_b["sequence"] == 14, f"右侧视图序号应为 14，实际 {pin_b['sequence']}")

            # 4) 两个视图都已固定：取内存基线并开始峰值采样。
            time.sleep(0.2)
            baseline = max(rss_kib(server.pid) for _ in range(10))
            sampler = RssPeak(server.pid)
            sampler.start()

            # 5) 以 7 条/页逐页核对完整差异。
            rows, pages, last = collect(app, left, right, 7)
            require(pages == 4 and len(rows) == 24,
                    f"7 条/页应得 4 页 24 行（实际 {pages} 页 {len(rows)} 行）")
            require([r["key"] for r in rows] == sorted(r["key"] for r in rows),
                    "差异行必须按键序跨页有序")
            require(last["counts"] == {"added": 8, "deleted": 8, "revised": 8, "all": 24},
                    f"分类计数应为 8/8/8/24，实际 {last['counts']}")
            signature_7 = signature(rows)
            expected = ([f"k/{i:04d}" for i in range(8)] +
                        [f"k/{i:04d}" for i in range(100, 108)] +
                        [f"k/{i:04d}" for i in range(2400, 2408)])
            require(sorted(signature_7) == sorted(expected), "差异键集合必须恰好是 24 个改动键")

            for i in range(8):
                kind, left_side, right_side = signature_7[f"k/{i:04d}"]
                require(kind == "revised" and left_side and right_side,
                        f"k/{i:04d} 应为两侧俱在的修订")
                require(left_side[1] == base_value(i) and len(left_side[1]) == VALUE_BYTES,
                        f"k/{i:04d} 左侧值/长度不符")
                require(right_side[0] > left_side[0],
                        f"k/{i:04d} 两侧修订序号应不同")
                if i == 1:
                    require(left_side[1] == right_side[1] == base_value(1)
                            and left_side[0] != right_side[0],
                            "k/0001 改回原值后仍须按修订列出（值同、序号不同）")
                else:
                    require(right_side[1] == revised_value(i, 1)
                            and len(right_side[1]) == VALUE_BYTES
                            and right_side[1].isascii(),
                            f"k/{i:04d} 右侧 4096 字节 ASCII 新值不符")
            for i in range(100, 108):
                kind, left_side, right_side = signature_7[f"k/{i:04d}"]
                require(kind == "deleted" and left_side is not None and right_side is None
                        and left_side[1] == base_value(i), f"k/{i:04d} 删除行两侧内容不符")
            for j, i in enumerate(range(2400, 2408)):
                kind, left_side, right_side = signature_7[f"k/{i:04d}"]
                require(kind == "added" and left_side is None and right_side is not None
                        and right_side[1] == added_value(j) and right_side[0] == 14,
                        f"k/{i:04d} 新增行两侧内容不符")

            # 6) 其它页大小给出同一完整差异。
            rows_1, pages_1, _ = collect(app, left, right, 1)
            rows_200, pages_200, page_200 = collect(app, left, right, 200)
            _, default_page = app.get(f"/api/diff?left={left}&right={right}")
            require(pages_1 == 24 and len(rows_1) == 24, "limit=1 应逐键 24 页")
            require(pages_200 == 1 and page_200["next_after"] is None, "limit=200 应一页完成")
            require(len(default_page["rows"]) == 24 and default_page["next_after"] is None,
                    "默认页大小（40）应一次返回全部 24 行")
            require(signature(rows_1) == signature_7 == signature(rows_200)
                    == signature(default_page["rows"]), "不同页大小的完整差异必须一致")

            # 7) 调换两侧：新增/删除互换，修订保留且左右互换。
            swapped, _, swap_last = collect(app, right, left, 200)
            swapped_sig = signature(swapped)
            swap_ok = swap_last["counts"] == {"added": 8, "deleted": 8, "revised": 8, "all": 24}
            for key, (kind, lside, rside) in swapped_sig.items():
                original = signature_7[key]
                if original[0] == "added":
                    swap_ok &= kind == "deleted" and lside == original[2] and rside is None
                elif original[0] == "deleted":
                    swap_ok &= kind == "added" and lside is None and rside == original[1]
                else:
                    swap_ok &= kind == "revised" and lside == original[2] and rside == original[1]
            require(swap_ok, "调换两侧后新增与删除必须互换、修订两侧值与修订互换")

            # 8) 读第一批后提交新批次并归并，续页仍属于原读点对。
            _, first = app.get(f"/api/diff?left={left}&right={right}&limit=5")
            cursor = first["next_after"]
            require(len(first["rows"]) == 5 and cursor, "第一批 5 条带续页游标")
            app.post("/api/commit", {"changes": [
                {"key": "k/0999", "value": revised_value(999, 9)},
                {"key": "k/9999", "value": added_value(99)}]})
            _, job = app.post("/api/maintenance", {"kind": "compact"})
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                _, state = app.get("/api/volume")
                if state["job"]["id"] != job["id"] or state["job"]["state"] in ("complete", "failed"):
                    require(state["job"]["state"] == "complete", f"归并作业失败：{state['job']}")
                    break
                time.sleep(0.01)
            # 从原游标继续（第一批已取 5 条，后续页沿用同一个 after）。
            continued = list(first["rows"])
            after = cursor
            while after is not None:
                status, page = app.get(
                    "/api/diff?" + urllib.parse.urlencode(
                        {"left": left, "right": right, "limit": 5, "after": after}))
                require(status == 200, f"归并后续页失败：{page}")
                continued.extend(page["rows"])
                after = page["next_after"]
            require(len(continued) == 24 and len({r["key"] for r in continued}) == 24,
                    "归并后从原位置续读仍得到 24 个唯一差异键")
            require(signature(continued) == signature_7,
                    "后续差异必须仍属于原来的一对读点（值与修订不变）")

            # 9) 暂停后释放一侧再续读：明确指出失效侧。
            _, pin_l = app.post("/api/views", {})
            dead_left, alive_right = pin_l["view"], app.post("/api/views", {})[1]["view"]
            app.delete(f"/api/views/{dead_left}")
            status, error_left = app.get(
                f"/api/diff?left={dead_left}&right={alive_right}&after=k/0005",
                expected=(410,))
            require(status == 410 and error_left.get("side") == "left"
                    and "左" in error_left.get("message", ""),
                f"左侧失效须返回 410 且标明 side=left：{error_left}")
            _, pin_r = app.post("/api/views", {})
            alive_left, dead_right = pin_r["view"], app.post("/api/views", {})[1]["view"]
            app.delete(f"/api/views/{dead_right}")
            status, error_right = app.get(
                f"/api/diff?left={alive_left}&right={dead_right}", expected=(410,))
            require(status == 410 and error_right.get("side") == "right"
                    and "右" in error_right.get("message", ""),
                f"右侧失效须返回 410 且标明 side=right：{error_right}")

            # 10) 命名差异会话同样逐页工作，并在视图释放后报告失效侧。
            _, session_pair_l = app.post("/api/views", {})
            session_left = session_pair_l["view"]
            session_right = app.post("/api/views", {})[1]["view"]
            _, session = app.post("/api/diffs", {"left": session_left, "right": session_right})
            sid = session["diff"]
            session_rows, session_pages, _ = collect(app, session_left, session_right, 6, session=sid)
            require(len(session_rows) == 0 and session_pages == 1,
                    "同一最新读点对的会话差异应为空")
            app.delete(f"/api/views/{session_left}")
            status, session_error = app.get(f"/api/diffs/{sid}", expected=(410,))
            require(status == 410 and session_error.get("side") == "left",
                    f"会话续页须报告左侧失效：{session_error}")

            # 11) 内存预算：差异核对窗口内服务进程额外峰值 RSS。
            sampler.stop()
            delta_kib = sampler.peak - baseline
            delta_bytes = delta_kib * 1024
            report = {
                "baseline_rss_kib": baseline,
                "diff_window_peak_rss_kib": sampler.peak,
                "extra_peak_mib": round(delta_bytes / 1024 / 1024, 3),
                "budget_mib": MEMORY_BUDGET // (1024 * 1024),
                "checks_failed": failures,
            }
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
            require(delta_bytes <= MEMORY_BUDGET,
                    f"额外峰值内存 {delta_bytes/1024/1024:.3f} MiB 超过 12 MiB 预算")
        finally:
            if sampler is not None:
                sampler.stop()
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()

    if failures:
        print(f"diff_review 失败：{len(failures)} 项", file=sys.stderr)
        return 1
    print("diff_review 全部契约与内存预算检查通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
