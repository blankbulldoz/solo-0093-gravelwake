import hashlib
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from itertools import islice

from .catalog import RunRef
from .disk import install
from .encoding import decode, encode
from .errors import RequestError, VolumeError
from .layout import new_run
from .records import Record

MAGIC = b"GWS1\n"
MAX_LINE = 32 * 1024


@dataclass(frozen=True, slots=True)
class Run:
    ref: RunRef
    keys: tuple
    records: tuple
    size: int

    def find(self, key):
        index = bisect_left(self.keys, key)
        return self.records[index] if index < len(self.keys) and self.keys[index] == key else None

    def scan(self, lower, upper, after):
        start = bisect_left(self.keys, lower) if lower is not None else 0
        if after is not None:
            start = max(start, bisect_right(self.keys, after))
        stop = bisect_left(self.keys, upper) if upper is not None else len(self.keys)
        return islice(self.records, start, max(stop, start))

    def public(self):
        return {"name": self.ref.name, "count": self.ref.count, "bytes": self.size,
                "first": self.keys[0], "last": self.keys[-1],
                "tombstones": sum(record.value is None for record in self.records)}


def write_run(root, records):
    records = tuple(records)
    if not records:
        return None
    digest = hashlib.sha256(MAGIC)
    name = new_run()
    path = root / name

    def write(stream):
        stream.write(MAGIC)
        for record in records:
            line = encode(record.disk()) + b"\n"
            stream.write(line)
            digest.update(line)

    install(path, write)
    ref = RunRef(name, digest.hexdigest(), len(records))
    return Run(ref, tuple(record.key for record in records), records, path.stat().st_size)


def open_run(root, ref, covered):
    digest = hashlib.sha256(MAGIC)
    records = []
    previous = ""
    try:
        with (root / ref.name).open("rb") as stream:
            if stream.read(len(MAGIC)) != MAGIC:
                raise ValueError("段头")
            while line := stream.readline(MAX_LINE + 1):
                if len(line) > MAX_LINE or not line.endswith(b"\n"):
                    raise ValueError("短段记录")
                record = Record.load(decode(line))
                if record.key <= previous or record.sequence > covered or len(records) >= ref.count:
                    raise ValueError("段顺序、水位或计数")
                records.append(record)
                previous = record.key
                digest.update(line)
            size = stream.tell()
        if len(records) != ref.count or digest.hexdigest() != ref.digest:
            raise ValueError("段校验")
        return Run(ref, tuple(record.key for record in records), tuple(records), size)
    except (FileNotFoundError, ValueError, RequestError, RecursionError) as exc:
        raise VolumeError("run-invalid", f"不可变段 {ref.name} 缺失或校验失败") from exc
