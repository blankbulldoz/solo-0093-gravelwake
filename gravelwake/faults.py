"""Deterministic publication checkpoints for the crash-rehearsal harness.

Checkpoints start disarmed in every process, including the HTTP server.  Only a
rehearsal worker that will itself be killed calls :func:`arm`, so an operator's
volume can never pause inside maintenance and a rehearsal can only interrupt the
one job and window it declared.
"""
import json
import sys
from threading import Lock

WINDOWS = ("written", "published", "retired")
KINDS = ("flush", "compact")

_TARGET = None
_LOCK = Lock()


def arm(target):
    """Arm one ``kind:window`` checkpoint; ``None`` disarms everything."""
    global _TARGET
    if target is not None:
        kind, _, window = target.partition(":")
        if kind not in KINDS or window not in WINDOWS:
            raise ValueError(f"无效故障窗口 {target!r}")
    _TARGET = target


def disarm():
    global _TARGET
    _TARGET = None


def armed():
    return _TARGET


def pause(kind, window, **facts):
    """Report the reached window and block until the rehearsal parent kills us."""
    if armed() != f"{kind}:{window}":
        return
    report = {"phase": "checkpoint", "kind": kind, "window": window, **facts}
    line = json.dumps(report, ensure_ascii=True, separators=(",", ":"),
                      sort_keys=True, allow_nan=False).encode("ascii") + b"\n"
    with _LOCK:
        sys.stdout.buffer.write(line)
        sys.stdout.buffer.flush()
        # Only one process-wide window is ever reported; disable immediately so
        # a later duplicate window cannot block a second time.
        disarm()
    # The parent observes this line and sends SIGKILL while this process waits
    # here.  A read returning means the harness failed to kill us.
    if sys.stdin.buffer.read(1):
        raise RuntimeError("故障窗口检查点被意外释放")
    raise RuntimeError("故障窗口检查点被意外关闭")
