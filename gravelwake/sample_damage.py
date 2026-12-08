import os

from .catalog import Catalog
from .encoding import encode
from .fixtures import transect
from .frames import pack


def _write(path, data, mode):
    with path.open(mode) as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def apply(root, case, sequence):
    catalog = Catalog.load(root)
    if case == "short-run":
        target = root / catalog.runs[0].name
        raw = target.read_bytes()
        _write(target, raw[:-2], "wb")
        return {"artifact": "run", "removed": 2}
    if case not in ("torn-tail", "reordered"):
        return None
    pending = transect()["pending"]
    pairs = [[item["key"], item["value"]] for item in pending]
    first = pack(encode([sequence + 1, pairs]))
    if case == "torn-tail":
        damaged = first[:-7]
    else:
        second = pack(encode([sequence + 2, [["ridge/k13", "次序样本"]]]))
        damaged = second + first
    _write(root / catalog.log, damaged, "ab")
    return {"artifact": "wal", "appended": len(damaged)}
