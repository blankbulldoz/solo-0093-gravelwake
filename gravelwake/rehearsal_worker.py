import os
import sys
from pathlib import Path

from .encoding import encode
from .engine import Volume
from .fixtures import transect
from .wait import finish_job


def emit(report):
    sys.stdout.buffer.write(encode(report) + b"\n")
    sys.stdout.buffer.flush()


def prepare(root, wait_for_cut):
    fixture = transect()
    with Volume(root) as volume:
        first = volume.commit(fixture["first"])
        pin = volume.pin()
        finish_job(volume, "flush")
        second = volume.commit(fixture["second"])
        finish_job(volume, "compact")
        third = volume.commit(fixture["third"])
        comparison = fixture["comparison"]
        current = volume.scan(**comparison)
        historical = volume.scan(**comparison, view=pin["view"])
        emit({"receipts": [first, second, third], "current": current, "historical": historical})
        if wait_for_cut:
            # Signal is issued by the parent only after receiving the receipts.
            sys.stdin.buffer.read(1)


def inspect(root):
    from .errors import VolumeError
    try:
        with Volume(root) as volume:
            emit({"state": "opened", "recovery": volume.recovery,
                  "scan": volume.scan(**transect()["comparison"])})
    except VolumeError as exc:
        emit({"state": "refused", "code": exc.code, "message": str(exc)})


if __name__ == "__main__":
    mode, directory = sys.argv[1:]
    if mode == "inspect":
        inspect(Path(directory))
    else:
        prepare(Path(directory), wait_for_cut=mode == "wait")
