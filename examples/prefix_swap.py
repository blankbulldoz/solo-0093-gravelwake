"""Prefix-swap acceptance runs against isolated, real-file Gravelwake volumes.

Covers the shift-change contract:

* day/ and night/ suffixes exchange in one confirmed revision;
* same suffix crosses to the opposite side, one-sided keys leave a tombstone,
  and deleted values never reappear;
* the swap never exposes a half-applied state and a pre-swap pinned read
  keeps the original contents;
* 1024 live keys (key <= 32 bytes, ASCII value <= 64 bytes) and the new
  persistent footprint stays under 256 KiB;
* an acknowledged swap followed by a hard process kill reopens identically
  twice;
* equal or nesting prefixes are rejected without changing the volume;
* unrelated keys keep committing while swap-related writes serialize into the
  two confirmed revisions.
"""
import argparse
import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from gravelwake.batch import MAX_BATCH
from gravelwake.engine import Volume
from gravelwake.errors import RequestError
from gravelwake.encoding import encode

DAY = "day/"
NIGHT = "night/"
EXTRA = "extra/"
MAX_VALUE = 64
PERSISTENT_BUDGET = 256 * 1024


def require(expression, message):
    if not expression:
        raise AssertionError(message)


def value_for(side, suffix):
    # ASCII only, exactly 64 bytes (the allowed maximum) so the persistent
    # footprint is measured against the worst-case value size.
    base = f"{side.strip('/')}-v-{suffix}-"
    return (base + ("." * MAX_VALUE))[:MAX_VALUE]


def build_dataset():
    """Return (changes, live day map, live night map, unrelated changes).

    The two prefixes together hold exactly 1024 live keys. Each side owns 510
    one-sided suffixes with distinct names, so after the swap those origins
    must become tombstones; two suffix names are shared across both prefixes
    so they exchange their opposite-side values in place.
    """
    changes, day, night, unrelated = [], {}, {}, []
    one_sided = 510
    for index in range(one_sided):
        day_suffix = f"d{index:03d}"
        night_suffix = f"n{index:03d}"
        day_key = DAY + day_suffix
        night_key = NIGHT + night_suffix
        day[day_key] = value_for(DAY, day_suffix)
        night[night_key] = value_for(NIGHT, night_suffix)
        changes.append({"key": day_key, "value": day[day_key]})
        changes.append({"key": night_key, "value": night[night_key]})
    for suffix in ("shared-a", "shared-b"):
        day_key, night_key = DAY + suffix, NIGHT + suffix
        day[day_key] = value_for(DAY, suffix)
        night[night_key] = value_for(NIGHT, suffix)
        changes.append({"key": day_key, "value": day[day_key]})
        changes.append({"key": night_key, "value": night[night_key]})
    require(len(day) + len(night) == 1024, "两前缀存活键合计须为 1024")
    for index in range(32):
        key = f"{EXTRA}n{index:02d}"
        unrelated.append({"key": key, "value": value_for(EXTRA, f"n{index:02d}")})
    return changes, day, night, unrelated


def commit_all(volume, changes):
    receipts = []
    for start in range(0, len(changes), MAX_BATCH):
        receipts.append(volume.commit(changes[start:start + MAX_BATCH]))
    return receipts


def _next_lower(last_key):
    # Only [a-zA-Z0-9/._-] are legal key bytes and a key is at most 96 bytes.
    # Appending "z" yields a strictly greater, still-valid lower bound while
    # the acceptance keys stay well under the length limit.
    require(len(last_key) < 96, "测试键达到长度上限，无法构造续读下界")
    return last_key + "z"


def _collect(volume, view=None):
    # The store only permits `after` paging on a pinned view, so walk the
    # ordered key space with strictly increasing lower bounds.
    rows, lower = {}, None
    while True:
        kwargs = {"limit": 200, "lower": lower}
        if view is not None:
            kwargs["view"] = view
        page = volume.scan(**kwargs)
        batch = page["rows"]
        for row in batch:
            rows[row["key"]] = row["value"]
        if len(batch) < 200:
            return rows
        lower = _next_lower(batch[-1]["key"])


def snapshot(volume):
    return _collect(volume)


def expected_after_swap(day, night):
    expected = {}
    for key, value in day.items():
        expected[NIGHT + key[len(DAY):]] = value  # day value moves under night/
    for key, value in night.items():
        expected[DAY + key[len(NIGHT):]] = value  # night value moves under day/
    return expected


def measure(root):
    return sum(path.stat().st_size for path in Path(root).iterdir() if path.is_file())


def run_acceptance():
    changes, day, night, unrelated = build_dataset()
    require(all(len(key) <= 32 for change in changes for key in (change["key"],)), "存在超过 32 字节的键")
    require(all(len(change["value"].encode("ascii")) <= MAX_VALUE for change in changes), "存在超过 64 字节的值")
    with TemporaryDirectory(prefix="gw-swap-") as directory:
        root = Path(directory)
        with Volume(root) as volume:
            before_bytes = measure(root)
            commit_all(volume, changes)
            commit_all(volume, unrelated)
            before = snapshot(volume)
            require(len(before) == 1024 + 32, "存活键基数不符合样本约定")

            # A pinned read fixed before the swap must keep the original image.
            pin = volume.pin()["view"]
            pinned = snapshot_pin(volume, pin)
            require(pinned == before, "固定视图未反映交换前图像")

            receipt = volume.swap({"left": DAY, "right": NIGHT})
            # The suffix universe is 510 day-only + 510 night-only + 2 shared
            # = 1024 suffixes; each lands under both prefixes (2048 records),
            # of which the 1020 one-sided origins are tombstones.
            require(receipt["count"] == 2 * (510 + 510 + 2), "交换记录数未覆盖全部后缀的两个落点")
            require(receipt["tombstones"] == 2 * 510, "单边键未在原位生成墓碑")
            swapped = snapshot(volume)
            target = {key: value for key, value in swapped.items()
                      if key.startswith(DAY) or key.startswith(NIGHT)}
            require(target == expected_after_swap(day, night), "交换后的键值映射不符合对侧原值")
            # One-sided suffixes leave a tombstone at the origin, so the old
            # value must never remain readable under its original key.
            for old_key, old_value in {**day, **night}.items():
                require(swapped.get(old_key) != old_value, f"旧值在交换后仍可读：{old_key}")
            # The shared suffixes exchange values: each origin key now shows
            # the opposite side's original value and remains live.
            for suffix in ("shared-a", "shared-b"):
                require(swapped[DAY + suffix] == night[NIGHT + suffix], "共享后缀未取到对侧值")
                require(swapped[NIGHT + suffix] == day[DAY + suffix], "共享后缀未取到对侧值")
            # One-sided origins are tombstones: their original keys are no
            # longer readable, but the relocated values now live under the
            # opposite prefix together with the exchanged shared suffixes.
            origin_day = [key for key in day if not key.endswith(("shared-a", "shared-b"))]
            origin_night = [key for key in night if not key.endswith(("shared-a", "shared-b"))]
            require(all(key not in swapped for key in origin_day), "day 单边键原位未成为缺失")
            require(all(key not in swapped for key in origin_night), "night 单边键原位未成为缺失")
            live_day = sorted(key for key in swapped if key.startswith(DAY))
            live_night = sorted(key for key in swapped if key.startswith(NIGHT))
            require(len(live_day) == len(live_night) == 512, "交换后每侧存活键数不符")
            # Relocated one-sided values are readable at their new prefix.
            require(swapped[NIGHT + "d000"] == day[DAY + "d000"], "day 值未搬运到 night 前缀")
            require(swapped[DAY + "n000"] == night[NIGHT + "n000"], "night 值未搬运到 day 前缀")
            # Unrelated keys remain untouched and readable.
            require(all(swapped[item["key"]] == item["value"] for item in unrelated),
                    "不相干键在交换后丢失或变化")
            # Old pinned read still shows the pre-swap contents.
            require(snapshot_pin(volume, pin) == before, "交换后固定视图被改写")
            volume.release(pin)

            after_bytes = measure(root)
            added = after_bytes - before_bytes
            require(0 < added <= PERSISTENT_BUDGET, f"交换新增持久数据 {added} 字节超出 256 KiB")
            require(volume.status()["wal_bytes"] == 0, "交换后仍有未落盘 WAL，崩溃语义不完整")
            summary = {"sequence": receipt["sequence"], "count": receipt["count"],
                       "tombstones": receipt["tombstones"], "run_bytes": receipt["run_bytes"],
                       "added_persistent_bytes": added, "live_keys": len(swapped)}
        # Reopen in a brand-new process state: the published revision survives.
        with Volume(root) as reopened:
            again = snapshot(reopened)
            require(again == swapped, "重开卷后交换结果不一致")
        return summary


def snapshot_pin(volume, token):
    return _collect(volume, view=token)


def run_reject():
    changes, day, night, unrelated = build_dataset()
    with TemporaryDirectory(prefix="gw-swap-reject-") as directory:
        root = Path(directory)
        with Volume(root) as volume:
            commit_all(volume, changes)
            # A legal 96-byte source key that would exceed the limit once moved
            # under a longer prefix must be rejected before any durable write.
            short_pref, long_pref, suffix = "h" * 10, "z" * 20, "t" * 86
            boundary_key = short_pref + suffix
            volume.commit([{"key": boundary_key, "value": "boundary"}])
            baseline = measure(root)
            for bad in ({"left": DAY, "right": DAY},
                        {"left": DAY, "right": "day"},
                        {"left": "day", "right": DAY},
                        {"left": DAY, "right": "da"},
                        {"left": "da", "right": DAY},
                        {"left": short_pref, "right": long_pref}):
                try:
                    volume.swap(bad)
                except RequestError:
                    pass
                else:
                    raise AssertionError(f"应拒绝的前缀未被拒绝：{bad}")
                require(measure(root) == baseline, "拒绝交换后卷文件发生变化")
                require(snapshot(volume)[boundary_key] == "boundary", "拒绝交换后数据被修改")
        return {"rejected": 6, "volume_bytes": baseline}


def run_concurrent():
    changes, day, night, unrelated = build_dataset()
    target_key = DAY + "d000"          # a one-sided day key before the swap
    relocated_key = NIGHT + "d000"     # where its value lands after the swap
    with TemporaryDirectory(prefix="gw-swap-conc-") as directory:
        with Volume(Path(directory)) as volume:
            commit_all(volume, changes)
            unrelated_writes = [
                {"key": f"{EXTRA}race{index:02d}", "value": value_for(EXTRA, f"race{index:02d}")}
                for index in range(64)]
            target_write = [{"key": target_key, "value": "customer-overwrite"}]

            def order_once(delay_swap):
                swap = {"left": DAY, "right": NIGHT}

                def delayed_swap():
                    if delay_swap:
                        time.sleep(0.05)
                    return volume.swap(swap)

                with ThreadPoolExecutor(max_workers=4) as pool:
                    swap_job = pool.submit(delayed_swap)
                    unrelated_job = pool.submit(commit_all, volume, unrelated_writes)
                    target_job = pool.submit(volume.commit, target_write)
                    return swap_job.result(), unrelated_job.result(), target_job.result()

            results = []
            for delay_swap in (False, True):
                # Re-seed the target to a known value before each interleaving.
                volume.commit([{"key": target_key, "value": day[target_key]}])
                swap_receipt, _unrelated_receipts, target_receipt = order_once(delay_swap)
                rows = snapshot(volume)
                # Every unrelated write is present: unrelated keys never block.
                require(all(rows[item["key"]] == item["value"] for item in unrelated_writes),
                        "并发的不相干键未能继续写入")
                # The two confirmed revisions have a strict total order.
                swap_seq = swap_receipt["sequence"]
                commit_seq = target_receipt["sequence"]
                require(swap_seq != commit_seq, "交换与客户提交共用了序号")
                if commit_seq > swap_seq:
                    # Commit landed after the swap. The swap tombstoned day/d000
                    # and moved the original day value to night/d000; the later
                    # commit revives day/d000 without touching the relocated copy.
                    require(rows[target_key] == "customer-overwrite", "后到提交未覆盖交换结果")
                    require(rows[relocated_key] == day[target_key], "交换搬运的值被并发写污染")
                    order = "commit-after-swap"
                else:
                    # Swap landed after the commit: the customer value took part
                    # in the exchange and crossed to the night side. The day
                    # origin must never retain the customer value (it is a
                    # tombstone here because the suffix is one-sided).
                    require(rows[relocated_key] == "customer-overwrite", "先到提交的值未参与交换")
                    require(rows.get(target_key) != "customer-overwrite", "交换后原前缀仍残留客户值")
                    order = "swap-after-commit"
                results.append({"swap_sequence": swap_seq, "commit_sequence": commit_seq,
                                "order": order})
            require({item["order"] for item in results} ==
                    {"commit-after-swap", "swap-after-commit"}, "未覆盖两种确认顺序")
            return {"interleavings": results}


def run_crash():
    changes, day, night, unrelated = build_dataset()
    with TemporaryDirectory(prefix="gw-swap-spec-") as spec_dir, \
            TemporaryDirectory(prefix="gw-swap-crash-") as directory:
        spec_path = Path(spec_dir) / "spec.json"
        spec_path.write_bytes(encode({"changes": changes + unrelated,
                                      "swap": {"left": DAY, "right": NIGHT}}))
        root = Path(directory)
        worker = [sys.executable, "-m", "gravelwake.swap_worker", "wait", str(root), str(spec_path)]
        with subprocess.Popen(worker, cwd=ROOT, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE) as proc:
            line = proc.stdout.readline()
            require(line, "交换演练子进程未给出确认")
            prepared = json.loads(line)
            proc.kill()
            proc.wait(timeout=5)
            require(proc.returncode == -9, "子进程未按硬终止方式退出")
        expected = expected_after_swap(day, night)
        views = []
        for _ in range(2):
            inspector = [sys.executable, "-m", "gravelwake.swap_worker", "inspect", str(root)]
            result = subprocess.run(inspector, cwd=ROOT, check=True,
                                    stdout=subprocess.PIPE, timeout=20)
            report = json.loads(result.stdout)
            require(report["state"] == "opened", "硬终止后卷未能打开")
            require(report["head"] == prepared["head"] == prepared["swap"]["sequence"],
                    "重开序号与交换确认不一致")
            views.append(report)
        require(views[0] == views[1], "两次重开结果不一致")
        target = {key: value for key, value in views[0]["rows"]
                  if key.startswith(DAY) or key.startswith(NIGHT)}
        require(target == expected, "硬终止重开后交换内容不符")
        reopened_rows = dict(views[0]["rows"])
        require(all(reopened_rows[item["key"]] == item["value"] for item in unrelated),
                "硬终止重开后不相干键丢失")
        return {"exit_signal": -9, "head": views[0]["head"],
                "reopen_equal": True, "rows": len(views[0]["rows"])}


FLOWS = {"acceptance": run_acceptance, "reject": run_reject,
         "concurrent": run_concurrent, "crash": run_crash}

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("flow", choices=FLOWS)
    print(json.dumps(FLOWS[parser.parse_args().flow](), ensure_ascii=False, indent=2))
