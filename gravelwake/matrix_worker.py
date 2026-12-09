"""R007 三路径回执对照演练的隔离子进程。

每个进程只打开一个隔离卷，按编排器指定的中断点停在“待中断”状态，
由父进程（gravelwake.matrix）在核对管道事件后实际 SIGKILL。

协议：stdout 每行一个 JSON 事件（gravelwake.encoding 编码，ASCII）。
- cut <root> <path-mode>：播种相同初始数据 → 构造目标批 → 到达指定中断点后
  发出 cut-ready 并阻塞在 stdin，等待父进程终止。
- inspect <root>：以全新进程打开卷，回传恢复报告与目标键区间读取结果。
- cover <root> <external-id>：第一次重开记录之后，提交覆盖批并回传回执。
"""
import os
import sys
from pathlib import Path

from .batch import build_records, parse_batch
from .encoding import encode
from .engine import Volume
from .frames import HEADER, pack
from .matrix import PLAN


def emit(report):
    sys.stdout.buffer.write(encode(report) + b"\n")
    sys.stdout.buffer.flush()


def _scan(volume):
    return volume.scan(**PLAN["scan"])


def cut(root, mode):
    batches = {item["role"]: item for item in PLAN["batches"]}
    seed = batches["seed"]
    target = batches["target"]
    with Volume(root) as volume:
        seed_receipt = volume.commit(seed["changes"])
        emit({"event": "seeded", "mode": mode, "pid": os.getpid(),
              "external_id": seed["external_id"], "receipt": seed_receipt,
              "scan": _scan(volume)})

        if mode == "acked":
            # 路径甲：目标批走真实提交路径，回执作为事件完整交给父进程，
            # 父进程读到回执后才终止本进程。
            receipt = volume.commit(target["changes"])
            emit({"event": "receipt", "mode": mode, "pid": os.getpid(),
                  "external_id": target["external_id"], "receipt": receipt})
            emit({"event": "cut-ready", "mode": mode, "pid": os.getpid(),
                  "cut": "after-target-receipt", "annotated_sequence": receipt["sequence"]})
        elif mode == "durable-unacked":
            # 路径乙：commit 返回意味着完整 WAL 帧已 write+flush+fsync，
            # 但本进程不发送目标批回执，只发出不带回执字段的中断坐标事件，
            # 随后被父进程终止 —— 回执始终未到达父进程。
            receipt = volume.commit(target["changes"])
            emit({"event": "cut-ready", "mode": mode, "pid": os.getpid(),
                  "cut": "after-target-durable-before-receipt",
                  "coordinates": {"external_id": target["external_id"],
                                  "sequence": receipt["sequence"],
                                  "frame_bytes": receipt["wal_bytes"],
                                  "log": volume._catalog.log}})
        elif mode == "partial-record":
            # 路径丙：不经过 Volume.commit 发布目标批，而是按真实帧格式
            # 写入一个被截断的前缀（完整帧头 + 半截载荷）并 fsync，
            # 形成“尚未形成完整持久记录”的尾帧，随后等待终止。
            sequence = volume._head + 1
            parsed_changes = parse_batch(target["changes"])
            records = build_records(parsed_changes, sequence, volume._lookup)
            payload = encode([sequence, [[record.key, record.value] for record in records]])
            frame = pack(payload)
            prefix_len = HEADER.size + max(1, len(payload) // 2)
            partial = frame[:prefix_len]
            log_path = Path(root) / volume._catalog.log
            with log_path.open("ab") as stream:
                stream.write(partial)
                stream.flush()
                os.fsync(stream.fileno())
            emit({"event": "cut-ready", "mode": mode, "pid": os.getpid(),
                  "cut": "mid-target-frame",
                  "coordinates": {"external_id": target["external_id"],
                                  "claimed_sequence": sequence,
                                  "full_frame_bytes": len(frame),
                                  "partial_bytes": len(partial),
                                  "declared_payload_bytes": len(payload),
                                  "log": volume._catalog.log}})
        else:
            raise SystemExit(f"未知中断模式：{mode}")

        # 停在待中断阶段；父进程直接 SIGKILL，不依赖本进程退出。
        sys.stdin.buffer.read(1)


def inspect(root):
    from .errors import VolumeError
    try:
        with Volume(root) as volume:
            scan = _scan(volume)
            emit({"event": "opened", "state": "opened", "pid": os.getpid(),
                  "head": volume.status()["head"], "recovery": volume.recovery,
                  "scan": scan})
    except VolumeError as exc:
        emit({"event": "opened", "state": "refused", "code": exc.code,
              "message": str(exc), "pid": os.getpid()})


def cover(root, external_id):
    batch = next(item for item in PLAN["batches"]
                 if item["role"] == "cover" and item["external_id"] == external_id)
    with Volume(root) as volume:
        receipt = volume.commit(batch["changes"])
        emit({"event": "cover-done", "external_id": external_id,
              "receipt": receipt, "scan": _scan(volume)})


if __name__ == "__main__":
    arguments = sys.argv[1:]
    if len(arguments) < 2:
        raise SystemExit("用法：matrix_worker cut|inspect|cover <root> [mode|external-id]")
    command, directory = arguments[0], Path(arguments[1])
    if command == "cut":
        cut(directory, arguments[2])
    elif command == "inspect":
        inspect(directory)
    elif command == "cover":
        cover(directory, arguments[2])
    else:
        raise SystemExit(f"未知子命令：{command}")
