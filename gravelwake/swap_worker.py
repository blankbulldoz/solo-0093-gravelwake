import sys
from pathlib import Path

from .batch import MAX_BATCH
from .encoding import decode, encode
from .engine import Volume


def emit(report):
    sys.stdout.buffer.write(encode(report) + b"\n")
    sys.stdout.buffer.flush()


def _load_spec(path):
    spec = decode(Path(path).read_bytes())
    if not isinstance(spec, dict) or not isinstance(spec.get("changes"), list):
        raise ValueError("交换演练规格须含 changes 列表")
    return spec


def prepare(root, spec_path, wait_for_cut):
    spec = _load_spec(spec_path)
    with Volume(root) as volume:
        changes = spec["changes"]
        receipts = []
        for start in range(0, len(changes), MAX_BATCH):
            receipts.append(volume.commit(changes[start:start + MAX_BATCH]))
        swap = spec.get("swap")
        ack = volume.swap(swap) if swap else None
        emit({"receipts": receipts, "swap": ack, "head": volume.status()["head"]})
        if wait_for_cut:
            # The parent sends the cut only after observing the durable receipt.
            sys.stdin.buffer.read(1)


def inspect(root):
    from .errors import VolumeError
    try:
        with Volume(root) as volume:
            rows, lower = [], None
            while True:
                kwargs = {"limit": 200, "lower": lower}
                page = volume.scan(**kwargs)
                rows.extend([row["key"], row["value"]] for row in page["rows"])
                if len(page["rows"]) < 200:
                    break
                lower = page["rows"][-1]["key"] + "z"
            emit({"state": "opened", "head": volume.status()["head"], "rows": rows})
    except VolumeError as exc:
        emit({"state": "refused", "code": exc.code, "message": str(exc)})


if __name__ == "__main__":
    mode, directory, *rest = sys.argv[1:]
    root = Path(directory)
    if mode == "inspect":
        inspect(root)
    else:
        prepare(root, rest[0], wait_for_cut=mode == "wait")
