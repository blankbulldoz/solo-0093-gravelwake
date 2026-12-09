import sys
from pathlib import Path

from . import faults
from .encoding import encode
from .engine import Volume
from .fixtures import transect
from .wait import finish_job

# Two settled layers, then one batch that is the acknowledged receipt.  The
# first batch is an overwrite of a key already published, the second is a batch
# that both overwrites another key and deletes a third one in the same batch.
FIRST = ({"key": "shoal/a14", "value": "叠写一"},
         {"key": "ridge/k07", "value": "叠写二"})
LAST = ({"key": "shoal/a14", "value": "同批覆盖"},
        {"key": "ridge/k07", "delete": True},
        {"key": "ridge/k12", "value": "同批删除后"})


def emit(report):
    sys.stdout.buffer.write(encode(report) + b"\n")
    sys.stdout.buffer.flush()


def _status(volume):
    state = volume.status()
    return {"head": state["head"], "generation": state["generation"],
            "covered": state["covered"], "log": state["log"],
            "active_count": state["active_count"],
            "runs": [{"name": run["name"], "count": run["count"]}
                     for run in state["runs"]]}


def _settle(volume, rows):
    """Commit the rows and flush them into their own run layer."""
    receipt = volume.commit(list(rows))
    finish_job(volume, "flush")
    return receipt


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


def crash(root, target, layers):
    """Run the armed job on a freshly built volume and block at its window."""
    with Volume(root) as volume:
        # Two settled layers, then the last batch.  A compact sample flushes
        # that last batch too, leaving an empty active layer so the merge
        # really runs over published runs only.
        _settle(volume, FIRST)
        if layers >= 3:
            _settle(volume, transect()["second"])
        receipt = volume.commit(list(LAST))
        if layers >= 3:
            finish_job(volume, "flush")
        expected = volume.scan(limit=200)
        baseline = _status(volume)
        emit({"phase": "armed", "receipt": receipt, "baseline": baseline,
              "expected": expected, "target": target})
        # Only the maintenance job under test may hit the armed window.
        faults.arm(target)
        kind, window = target.split(":", 1)
        volume.rehearse(kind, window)
    # Reaching here means the armed window was missed and nothing interrupted it.
    raise RuntimeError("演练未命中所声明的故障窗口")


def inspect(root):
    from .errors import VolumeError
    try:
        with Volume(root) as volume:
            emit({"state": "opened", "recovery": volume.recovery,
                  "status": _status(volume),
                  "scan": volume.scan(**transect()["comparison"]),
                  "full": volume.scan(limit=200)})
    except VolumeError as exc:
        emit({"state": "refused", "code": exc.code, "message": str(exc)})


if __name__ == "__main__":
    mode = sys.argv[1]
    directory = Path(sys.argv[2])
    if mode == "inspect":
        inspect(directory)
    elif mode == "crash":
        crash(directory, sys.argv[3], int(sys.argv[4]))
    else:
        prepare(directory, wait_for_cut=mode == "wait")
