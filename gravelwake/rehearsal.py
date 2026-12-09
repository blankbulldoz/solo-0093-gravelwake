import os
import selectors
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import BoundedSemaphore
from time import monotonic

from .encoding import decode
from .errors import RequestError
from .sample_damage import apply

CASES = ("clean", "killed", "torn-tail", "reordered", "short-run", "publication-windows")
_ADMISSION = BoundedSemaphore(1)
_PROJECT = Path(__file__).resolve().parent.parent


def _worker(mode, root, *extra):
    return [sys.executable, "-m", "gravelwake.rehearsal_worker", mode, str(root), *extra]


def _prepare(root, kill):
    with subprocess.Popen(_worker("wait" if kill else "prepare", root), cwd=_PROJECT,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            if kill:
                with selectors.DefaultSelector() as wait:
                    wait.register(proc.stdout, selectors.EVENT_READ)
                    if not wait.select(timeout=12):
                        raise TimeoutError("演练未收到确认")
                # The fixed sample emits one small, newline-terminated pipe write.
                first = os.read(proc.stdout.fileno(), 65536)
                proc.kill()
                remainder, _ = proc.communicate(timeout=3)
                raw = first + remainder
                if proc.returncode != -9:
                    raise RuntimeError("演练子进程未按预期中断")
            else:
                raw, _ = proc.communicate(timeout=12)
                if proc.returncode:
                    raise RuntimeError("演练准备失败")
            return decode(raw), proc.returncode
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()


def _inspect(root):
    start = monotonic()
    result = subprocess.run(_worker("inspect", root), cwd=_PROJECT, check=True,
                            stdout=subprocess.PIPE, timeout=12)
    return {**decode(result.stdout), "elapsed_ms": round((monotonic() - start) * 1000, 2)}


def rehearse(case):
    if case not in CASES:
        raise RequestError("演练类型无效")
    if not _ADMISSION.acquire(blocking=False):
        raise RequestError("已有一个隔离演练运行中", 429)
    try:
        if case == "publication-windows":
            from .publication import matrix, sample_report
            return matrix(sample_report=sample_report)
        with TemporaryDirectory(prefix="gw-rehearsal-") as directory:
            root = Path(directory)
            before, exit_code = _prepare(root, case != "clean")
            damage = apply(root, case, before["current"]["sequence"])
            first, second = _inspect(root), _inspect(root)
            expected = before["current"]
            return {"case": case, "before": before, "exit_code": exit_code,
                    "damage": damage, "first": first, "second": second,
                    "same_view": first.get("scan") == expected == second.get("scan"),
                    "same_class": (first["state"], first.get("code")) ==
                                  (second["state"], second.get("code"))}
    finally:
        _ADMISSION.release()
