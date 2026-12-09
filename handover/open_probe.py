#!/usr/bin/env python3
"""接班人使用的“实际打开”探针：对一份可写卷副本执行一次真实打开。

- 只打开调用方通过参数给出的目录（通常是每案唯一的 work copy）；
- 走与服务完全相同的 `gravelwake.engine.Volume -> gravelwake.recovery.mount` 路径；
- 把实际结果以单个 JSON 文档写到 stdout（由 drill.py 落盘为证据）。

用法：
    python3 handover/open_probe.py /path/to/work-copy
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from gravelwake.engine import Volume  # noqa: E402
from gravelwake.errors import VolumeError  # noqa: E402


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: open_probe.py <volume-copy-dir>", file=sys.stderr)
        return 2
    root = Path(sys.argv[1]).resolve()
    started = time.time()
    result: dict = {
        "probe": "handover/open_probe.py",
        "root": str(root),
        "python": sys.version.split()[0],
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
    }
    try:
        with Volume(root) as volume:
            page = volume.scan(limit=200)
            status = volume.status()
            result.update({
                "state": "opened",
                "code": None,
                "message": None,
                "recovery": volume.recovery,
                "mount_head": status["head"],
                "catalog_generation": status["generation"],
                "catalog_covered": status["covered"],
                "wal_bytes": status["wal_bytes"],
                "scan_sequence": page["sequence"],
                "scan_generation": page["generation"],
                "visible_count": len(page["rows"]),
                "rows": page["rows"],
            })
    except VolumeError as exc:
        # 恢复路径的确定性拒绝（wal-order / run-invalid / wal-checksum ...）。
        result.update({"state": "refused", "code": exc.code, "message": str(exc)})
    except BaseException as exc:  # noqa: BLE001 - 探针必须把任何实际结果留证
        result.update({"state": "error", "code": type(exc).__name__,
                       "message": f"{type(exc).__name__}: {exc}"})
    result["elapsed_ms"] = round((time.time() - started) * 1000, 2)
    sys.stdout.write(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
