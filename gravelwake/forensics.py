"""离线卷的只读取证入口。

正常启动（``gravelwake.recovery.mount`` / ``gravelwake.engine.Volume``）会先核验
清单引用的全部已发布段，段变短或摘要不符时直接拒绝打开。值班核对发生在停服期间的
离线副本上，本模块因此：

* 全程只以 ``rb`` 打开文件，不获取 ``writer.lock``、不截断 WAL、不回收文件；
* 读取 ``catalog.gwc`` 的落盘水位 ``covered``，从 ``covered + 1`` 开始走当前 WAL；
* 只采信第一个断点之前“帧完整、校验通过、序号连续、批次结构有效”的记录；
* 同一键以采信区间内最后一笔更新或删除为准，并给出序号与帧内坐标以便回查；
* 未在采信区间出现的目标键一律为 ``unknown``（只在数据段中、或首次出现在断点处
  及其后的键都属于这一类）。

入口有三种形态：

* 库 API：:func:`query_forensics`
* 一次性 CLI：``python3 -m gravelwake.forensics --volume DIR --keys-file keys.json``
* 只读 HTTP 服务：``python3 -m gravelwake.forensics --volume DIR --serve``
"""

import argparse
import hashlib
import json
import re
import sys
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from .catalog import Catalog
from .encoding import decode, encode
from .errors import RequestError, VolumeError
from .frames import read_frame
from .keys import key as validate_key
from .wal import unpack_records

MAX_FORENSIC_KEYS = 200
_READ_CHUNK = 1 << 20

# 断点分类（与正常恢复的拒绝码区分：取证不拒绝整卷，只在断点处截断采信区间）。
BREAK_TORN_TAIL = "torn-tail"          # 帧头或载荷未写完
BREAK_HEADER = "frame-header-corrupt"  # 帧魔数/长度/校验字段损坏
BREAK_CHECKSUM = "checksum-mismatch"  # 完整帧但 CRC 不符
BREAK_ORDER = "sequence-gap"           # 完整帧序号不连续（跳号/倒置）
BREAK_PAYLOAD = "payload-invalid"      # 校验通过但批次结构无效


@dataclass(frozen=True, slots=True)
class Winning:
    """某个目标键在采信区间内的最后一笔操作。"""

    key: str
    sequence: int
    value: str | None
    log: str
    frame_offset: int
    frame_length: int
    record_index: int

    def evidence(self):
        return {
            "log": self.log,
            "frame_offset": self.frame_offset,
            "frame_length": self.frame_length,
            "sequence": self.sequence,
            "record_index": self.record_index,
        }


def coerce_keys(value):
    """把 CLI/HTTP 传入的键集合规整为字符串列表，并执行 1–200 上限与键名校验。"""
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("["):
            try:
                value = decode(text.encode("utf-8"))
            except (ValueError, RecursionError) as exc:
                raise RequestError("键列表 JSON 格式无效") from exc
        else:
            value = [part for part in re.split(r"[,\s]+", text) if part]
    if not isinstance(value, list):
        raise RequestError("键须以 JSON 数组提供")
    if not 1 <= len(value) <= MAX_FORENSIC_KEYS:
        raise RequestError(f"一次取证须查询 1–{MAX_FORENSIC_KEYS} 个键")
    keys = []
    for item in value:
        if not isinstance(item, str):
            raise RequestError("键须为文本")
        keys.append(validate_key(item))
    return keys


def load_keys_file(path):
    raw = Path(path).read_bytes()
    try:
        parsed = decode(raw)
    except (ValueError, RecursionError):
        text = raw.decode("utf-8", errors="replace")
        parsed = [part for part in re.split(r"[,\s]+", text) if part]
    return coerce_keys(parsed)


def fingerprint_volume(root):
    """返回卷内全部普通文件的内容摘要（相对路径 -> sha256/字节数）。

    取证前后各取一次即可证明只读取证没有改动卷文件；摘要覆盖内容而非 mtime。
    """
    root = Path(root)
    fingerprint = {}
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(_READ_CHUNK), b""):
                digest.update(chunk)
        fingerprint[path.relative_to(root).as_posix()] = {
            "sha256": digest.hexdigest(),
            "bytes": path.stat().st_size,
        }
    return fingerprint


def _sha256_file(path):
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(_READ_CHUNK), b""):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def _run_evidence(root, ref):
    """只读核对清单引用的段文件；段变短/摘要不符只作为证据返回，不抛异常。"""
    path = root / ref.name
    item = {
        "name": ref.name,
        "catalog_count": ref.count,
        "catalog_digest": ref.digest,
        "exists": path.is_file(),
        "bytes": None,
        "sha256": None,
        "digest_ok": False,
    }
    if not item["exists"]:
        item["reason"] = "missing"
        return item
    actual, size = _sha256_file(path)
    item["bytes"] = size
    item["sha256"] = actual
    item["digest_ok"] = actual == ref.digest
    if not item["digest_ok"]:
        item["reason"] = "digest-mismatch"
    return item


def _peek_sequence(payload):
    try:
        parsed = decode(payload)
    except (ValueError, RecursionError):
        return None
    if isinstance(parsed, list) and len(parsed) == 2 and type(parsed[0]) is int:
        return parsed[0]
    return None


def _scan_log(root, catalog, wanted):
    """走查当前 WAL，返回 (winners, log_info)。

    遇到第一个断点即停止；断点之前的帧必须全部是完整且连续的。
    """
    log_path = root / catalog.log
    if not log_path.is_file():
        raise VolumeError("wal-missing", f"清单引用的 WAL 缺失：{catalog.log}")

    log_digest, log_size = _sha256_file(log_path)
    expected = catalog.covered + 1
    winners = {}
    accepted_frames = 0
    first_sequence = None
    last_sequence = None
    breakpoint = None

    with log_path.open("rb") as stream:
        while True:
            boundary = stream.tell()
            try:
                state, payload = read_frame(stream)
            except VolumeError as exc:
                kind = BREAK_CHECKSUM if exc.code == "wal-checksum" else BREAK_HEADER
                breakpoint = {
                    "kind": kind,
                    "code": exc.code,
                    "offset": boundary,
                    "expected_sequence": expected,
                    "actual_sequence": None,
                    "detail": str(exc),
                }
                break

            if state == "end":
                break

            if state == "torn-tail":
                breakpoint = {
                    "kind": BREAK_TORN_TAIL,
                    "code": "torn-tail",
                    "offset": boundary,
                    "expected_sequence": expected,
                    "actual_sequence": None,
                    "detail": "最后一帧头部或载荷不完整，止于最后可证实的完整边界",
                }
                break

            frame_length = stream.tell() - boundary
            try:
                records = unpack_records(payload, expected)
            except VolumeError as exc:
                kind = BREAK_ORDER if exc.code == "wal-order" else BREAK_PAYLOAD
                breakpoint = {
                    "kind": kind,
                    "code": exc.code,
                    "offset": boundary,
                    "frame_length": frame_length,
                    "expected_sequence": expected,
                    "actual_sequence": _peek_sequence(payload),
                    "detail": str(exc),
                }
                break

            if first_sequence is None:
                first_sequence = expected
            last_sequence = expected
            accepted_frames += 1
            for index, record in enumerate(records):
                if record.key in wanted:
                    winners[record.key] = Winning(
                        key=record.key,
                        sequence=record.sequence,
                        value=record.value,
                        log=catalog.log,
                        frame_offset=boundary,
                        frame_length=frame_length,
                        record_index=index,
                    )
            expected += 1

    accepted_bytes = breakpoint["offset"] if breakpoint else log_size

    # 断点之后（含未写完尾帧或被拒完整帧）的原始字节，仅用于标注目标键是否
    # 首次出现在断点处；这些字节绝不参与结论。
    tail_hints = {}
    if breakpoint is not None:
        with log_path.open("rb") as stream:
            stream.seek(breakpoint["offset"])
            tail = stream.read()
        for key in wanted:
            if key.encode("ascii") in tail:
                tail_hints[key] = True

    log_info = {
        "name": catalog.log,
        "bytes": log_size,
        "sha256": log_digest,
        "start_sequence": catalog.covered + 1,
        "frames_accepted": accepted_frames,
        "first_sequence": first_sequence,
        "last_sequence": last_sequence,
        "accepted_bytes": accepted_bytes,
        "breakpoint": breakpoint,
    }
    return winners, log_info, tail_hints


def query_forensics(root, keys):
    """对离线卷执行一次只读取证查询。

    ``keys`` 为 1–200 个合法键字符串（或可被 :func:`coerce_keys` 接受的形态）。
    返回可直接 JSON 序列化的结论报告。本函数不创建/修改/删除任何文件。
    """
    root = Path(root)
    keys = coerce_keys(keys)
    wanted = set(keys)

    catalog = Catalog.load(root)
    winners, log_info, tail_hints = _scan_log(root, catalog, wanted)
    runs = [_run_evidence(root, ref) for ref in catalog.runs]

    results = []
    counts = {"updated": 0, "deleted": 0, "unknown": 0}
    for key in keys:
        winning = winners.get(key)
        if winning is None:
            counts["unknown"] += 1
            at_breakpoint = tail_hints.get(key, False)
            result = {
                "key": key,
                "status": "unknown",
                "revision": None,
                "value": None,
                "evidence": None,
                "unknown_reason": (
                    "first-seen-at-breakpoint" if at_breakpoint
                    else "absent-from-accepted-log"
                ),
                "seen_in_unaccepted_bytes": at_breakpoint,
            }
        elif winning.value is None:
            counts["deleted"] += 1
            result = {
                "key": key,
                "status": "deleted",
                "revision": winning.sequence,
                "value": None,
                "evidence": winning.evidence(),
                "unknown_reason": None,
                "seen_in_unaccepted_bytes": False,
            }
        else:
            counts["updated"] += 1
            result = {
                "key": key,
                "status": "updated",
                "revision": winning.sequence,
                "value": winning.value,
                "evidence": winning.evidence(),
                "unknown_reason": None,
                "seen_in_unaccepted_bytes": False,
            }
        results.append(result)

    return {
        "schema": "gravelwake.forensic/v1",
        "read_only": True,
        "volume": str(root),
        "queried": len(keys),
        "key_limit": MAX_FORENSIC_KEYS,
        "catalog": {
            "generation": catalog.generation,
            "covered": catalog.covered,
            "log": catalog.log,
            "runs": [ref.name for ref in catalog.runs],
        },
        "log": log_info,
        "published_runs": runs,
        "counts": counts,
        "results": results,
    }


class ForensicHandler(BaseHTTPRequestHandler):
    """只读 HTTP 取证处理器；与工作台服务一样仅用标准库。"""

    server_version = "GravelwakeForensic/1"

    def log_message(self, *_args):
        return

    def _send_json(self, status, payload):
        data = encode(payload)
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if urlsplit(self.path).path == "/healthz":
            self._send_json(200, {"ok": True, "service": "gravelwake-forensic"})
            return
        self._send_json(404, {"message": "取证入口不存在", "code": "not-found"})

    def do_POST(self):
        if urlsplit(self.path).path != "/api/forensic":
            self._send_json(404, {"message": "取证入口不存在", "code": "not-found"})
            return
        try:
            try:
                size = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                raise RequestError("请求长度无效")
            if not 1 <= size <= 1 << 20:
                raise RequestError("请求体须为 1 MiB 以内的 JSON", 413)
            raw = self.rfile.read(size)
            if len(raw) != size:
                raise RequestError("请求体未完整送达")
            try:
                payload = decode(raw)
            except (ValueError, RecursionError) as exc:
                raise RequestError("JSON 格式无效") from exc
            if not isinstance(payload, dict) or set(payload) != {"keys"}:
                raise RequestError('请求须为 {"keys": ["键", ...]}，最多 200 个')
            report = query_forensics(self.server.volume_root, payload["keys"])
            self._send_json(200, report)
        except RequestError as exc:
            self._send_json(exc.status, {"message": str(exc), "code": "bad-request"})
        except VolumeError as exc:
            self._send_json(503, {"message": str(exc), "code": exc.code})
        except Exception:  # noqa: BLE001 - 入口需把错误以 JSON 交付
            self._send_json(500, {"message": "取证查询未完成", "code": "forensic-error"})


class ForensicServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, volume_root):
        self.volume_root = Path(volume_root)
        super().__init__(address, ForensicHandler)


def serve_forensic(root, host="127.0.0.1", port=8044):
    return ForensicServer((host, port), root)


def _cli_keys(args):
    if args.keys is not None:
        return coerce_keys(args.keys)
    if args.keys_json is not None:
        return coerce_keys(json.loads(args.keys_json))
    if args.keys_file is not None:
        return load_keys_file(args.keys_file)
    stdin_text = sys.stdin.read()
    if not stdin_text.strip():
        raise RequestError("须通过 --keys、--keys-json、--keys-file 或标准输入提供键列表")
    return coerce_keys(stdin_text)


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="python3 -m gravelwake.forensics",
        description="砾汛卷只读取证入口：从清单水位下一序号起采信首个断点前的连续完整日志。",
    )
    parser.add_argument("--volume", "-d", type=Path, required=True, help="离线卷目录")
    parser.add_argument("--keys", help="逗号或空白分隔的键列表")
    parser.add_argument("--keys-json", help='JSON 键数组，如 \'["ridge/k07"]\'')
    parser.add_argument("--keys-file", type=Path, help="JSON 数组文件，或每行一个键的文本文件")
    parser.add_argument("--serve", action="store_true", help="启动只读 HTTP 取证服务")
    parser.add_argument("--host", default="127.0.0.1", help="监听地址，默认环回")
    parser.add_argument("--port", type=int, default=8044, help="监听端口，默认 8044，0 为临时端口")
    args = parser.parse_args(argv)

    if args.serve:
        server = serve_forensic(args.volume, args.host, args.port)
        host, port = server.server_address[:2]
        print(
            f"砾汛只读取证入口 http://{host}:{port} · "
            f'POST /api/forensic  body={{"keys":[...]}}  最多 {MAX_FORENSIC_KEYS} 键',
            flush=True,
        )
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.shutdown()
            server.server_close()
        return 0

    try:
        keys = _cli_keys(args)
        report = query_forensics(args.volume, keys)
    except RequestError as exc:
        print(json.dumps({"message": str(exc), "code": "bad-request"}, ensure_ascii=False),
              file=sys.stderr)
        return 2
    except VolumeError as exc:
        print(json.dumps({"message": str(exc), "code": exc.code}, ensure_ascii=False),
              file=sys.stderr)
        return 3
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
