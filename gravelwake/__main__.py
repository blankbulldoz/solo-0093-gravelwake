import argparse
import json
import os
import signal
from pathlib import Path

from .encoding import decode, encode
from .engine import Volume
from .errors import VolumeError
from .http_server import WorkbenchServer
from .inspection import inspect
from .recovery import apply_finding


def _data_dir(value):
    return Path(value) if value is not None else Path(".gravelwake")


def _print(document):
    print(json.dumps(document, ensure_ascii=False, indent=2))


def run_inspect(args):
    root = _data_dir(args.data)
    root.mkdir(parents=True, exist_ok=True)
    finding = inspect(root)
    document = finding.handoff()
    if args.handoff:
        target = Path(args.handoff)
        target.write_bytes(encode(document))
    _print(document)
    # 检查只读：被拒绝的卷也以 0 退出并完整交付证据，是否处理交给值班人决定。
    return 0


def run_apply(args):
    root = _data_dir(args.data)
    document = decode(Path(args.handoff).read_bytes())
    applied, finding = apply_finding(root, document)
    _print({"applied": {"truncated_bytes": applied.truncated_bytes,
                        "reclaimed_files": applied.reclaimed},
            "state": finding.state,
            "head": finding.replay.sequence,
            "manifest": list(finding.manifest)})
    return 0


def run_open(args):
    with Volume(_data_dir(args.data)) as volume:
        _print({"state": "opened", "recovery": volume.recovery,
                "scan": volume.scan(limit=200)})
    return 0


def serve(args):
    def stop(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    try:
        with Volume(_data_dir(args.data)) as volume, WorkbenchServer(
                (args.host, args.port), volume) as http:
            address, port = http.server_address[:2]
            print(f"砾汛工作台 http://{address}:{port} · 提交 {volume.recovery['head']}", flush=True)
            try:
                http.serve_forever()
            except KeyboardInterrupt:
                pass
    except VolumeError as exc:
        return f"打开失败 [{exc.code}] {exc}\n"
    return 0


def main():
    parser = argparse.ArgumentParser(description="砾汛：本地有序键值存储与值班恢复入口")
    subparsers = parser.add_subparsers(dest="command")

    inspect_parser = subparsers.add_parser("inspect", help="只读检查卷并交接证据，不改动任何文件")
    inspect_parser.add_argument("--data", help="卷目录")
    inspect_parser.add_argument("--handoff", help="把交接依据额外落盘到该文件")
    inspect_parser.set_defaults(action=run_inspect)

    apply_parser = subparsers.add_parser("apply", help="按交接依据应用尾部截断与旧文件回收")
    apply_parser.add_argument("--data", required=True, help="卷目录")
    apply_parser.add_argument("--handoff", required=True, help="inspect 产出的交接依据文件")
    apply_parser.set_defaults(action=run_apply)

    open_parser = subparsers.add_parser("open", help="经现有挂载入口打开一次并打印恢复报告")
    open_parser.add_argument("--data", required=True, help="卷目录")
    open_parser.set_defaults(action=run_open)

    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8043)
    parser.add_argument("--data", help="卷目录（无命令时默认读 GRAVELWAKE_DATA 或 .gravelwake）")
    parser.set_defaults(action=serve)
    args = parser.parse_args()
    if args.command is None and args.data is None:
        args.data = os.environ.get("GRAVELWAKE_DATA")
    try:
        result = args.action(args)
    except VolumeError as exc:
        parser.exit(2, f"[{exc.code}] {exc}\n")
    if isinstance(result, str):
        parser.exit(2, result)


if __name__ == "__main__":
    main()
