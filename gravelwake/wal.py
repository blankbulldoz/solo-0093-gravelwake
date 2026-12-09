import os
from dataclasses import dataclass

from .batch import MAX_BATCH
from .disk import install
from .encoding import decode, encode
from .erasure import Erasure
from .errors import RequestError, VolumeError
from .frames import pack, read_frame
from .records import Record


@dataclass(frozen=True, slots=True)
class Replay:
    sequence: int
    active: dict
    erasures: tuple
    frames: int
    valid_bytes: int
    tail_bytes: int


def create(path):
    install(path, lambda stream: None)


def append(path, sequence, records, erasure=None):
    changes = [[record.key, record.value] for record in records]
    payload = [sequence, changes]
    if erasure is not None:
        payload.append([erasure.lower, erasure.upper])
    data = pack(encode(payload))
    with path.open("ab") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    return len(data)


def unpack_batch(payload, expected):
    try:
        parsed = decode(payload)
        if not isinstance(parsed, list) or len(parsed) not in (2, 3):
            raise ValueError("记录格式")
        sequence = parsed[0]
        changes = parsed[1]
        if type(sequence) is not int or sequence != expected:
            raise VolumeError("wal-order", f"WAL 预期序号 {expected}，实际为 {sequence}")
        if not isinstance(changes, list) or len(changes) > MAX_BATCH:
            raise ValueError("批大小")
        if any(not isinstance(row, list) or len(row) != 2 for row in changes):
            raise ValueError("操作格式")
        if not changes and len(parsed) != 3:
            raise ValueError("空批次")
        records = tuple(Record.load([name, sequence, value]) for name, value in changes)
        if len({record.key for record in records}) != len(records):
            raise ValueError("批内重复键")
        erasure = None
        if len(parsed) == 3:
            erasure = parse_erasure_payload(parsed[2], sequence)
        return records, erasure
    except (ValueError, RequestError, RecursionError) as exc:
        raise VolumeError("wal-payload", "WAL 批次结构无效") from exc


def parse_erasure_payload(raw, sequence):
    if not isinstance(raw, list) or len(raw) != 2:
        raise ValueError("区间结构")
    from .erasure import parse_erasure

    erasure = parse_erasure({"lower": raw[0], "upper": raw[1]})
    return Erasure(*erasure, sequence)


def replay(path, covered, erasures=()):
    active = {}
    sequence = covered
    erasures = list(erasures)
    try:
        with path.open("rb") as stream:
            while True:
                boundary = stream.tell()
                state, payload = read_frame(stream)
                if state != "frame":
                    size = os.fstat(stream.fileno()).st_size
                    return Replay(sequence, active, tuple(erasures), sequence - covered,
                                  boundary, size - boundary)
                records, erasure = unpack_batch(payload, sequence + 1)
                sequence += 1
                active.update((record.key, record) for record in records)
                if erasure is not None:
                    erasures.append(erasure)
    except FileNotFoundError as exc:
        raise VolumeError("wal-missing", "清单引用的 WAL 缺失") from exc


def truncate(path, boundary):
    with path.open("r+b") as stream:
        stream.truncate(boundary)
        stream.flush()
        os.fsync(stream.fileno())
