#!/usr/bin/env python3
"""R007 三路径回执对照演练的独立入口。

在本地 Linux 临时目录中启动一个真实的砾汛工作台（其数据卷即“正常工作卷”），
通过真实 HTTP 入口 ``POST /api/rehearsal {"case":"receipt-matrix"}`` 运行扩展
演练。演练内部再为三条对照路径各建隔离临时卷、实际启动并终止子进程。

运行：

    python3 examples/receipt-matrix.py            # 打印逐批裁定与完整 JSON
    GW_R007_KEEP=1 python3 examples/receipt-matrix.py   # 保留隔离组目录供复核

退出码 0 表示全部对照与证据抽除检查通过且整组 ≤ 10 秒、短写 ≤ 12 批。
"""
import argparse
import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(HERE))

import walkthrough as wt  # noqa: E402  （examples/ 已在 sys.path）
from gravelwake.matrix import verify_report, render_text  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true",
                        help="只输出完整报告 JSON（供自动化校验解析）")
    args = parser.parse_args()
    with TemporaryDirectory(prefix="gw-r007-work-") as work_root, wt.server(work_root) as app:
        wall_started = monotonic()
        report = app.call("/api/rehearsal", {"case": "receipt-matrix"}, timeout=30)
        wall_ms = round((monotonic() - wall_started) * 1000, 2)
        volume_status = app.status()

    problems = verify_report(report)
    work_receipt = (report.get("working_volume") or {}).get("receipt") or {}
    working_volume_confirmed = (
        work_receipt.get("sequence") is not None
        and volume_status.get("head", 0) >= work_receipt["sequence"])
    if not working_volume_confirmed:
        problems.append(
            f"正常工作卷状态 head={volume_status.get('head')} 未呈现演练期间确认写 "
            f"sequence={work_receipt.get('sequence')}")

    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
        if problems:
            print(json.dumps({"runner_problems": problems,
                              "wall_ms": wall_ms,
                              "working_volume_head": volume_status.get("head")},
                             ensure_ascii=False, indent=2), file=sys.stderr)
        return 1 if problems else 0

    print(render_text(report))
    print("\n===== 完整报告 JSON =====")
    print(json.dumps(report, ensure_ascii=False, indent=2))
    print(f"\n[runner] HTTP 往返墙钟 {wall_ms} ms；工作卷 head={volume_status.get('head')}；"
          f"演练窗口 {report['timing']['elapsed_ms']} ms；短写 "
          f"{report['batch_budget']['written']}/{report['batch_budget']['limit']} 批")

    if problems:
        print("\n[runner] 校验失败：", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return 1
    print("\n[runner] 三路径回执对照演练全部通过。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
