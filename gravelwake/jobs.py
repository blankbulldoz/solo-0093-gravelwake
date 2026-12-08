from concurrent.futures import ThreadPoolExecutor
from threading import Lock
from time import monotonic
from uuid import uuid4

from .errors import RequestError, VolumeError


class Jobs:
    def __init__(self):
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="gw-maintenance")
        self._lock = Lock()
        self._last = None

    def start(self, kind, action):
        with self._lock:
            if self._last and self._last["state"] == "running":
                raise RequestError("已有落盘或归并作业运行中", 409)
            job = {"id": uuid4().hex, "kind": kind, "state": "running"}
            self._last = job
            self._executor.submit(self._run, job, action)
            return job.copy()

    def _run(self, job, action):
        start = monotonic()
        try:
            fields = {"state": "complete", "result": action()}
        except (VolumeError, OSError):
            fields = {"state": "failed", "message": "持久操作失败，请重新打开卷"}
        except Exception:
            fields = {"state": "failed", "message": "维护作业异常终止"}
            raise
        finally:
            with self._lock:
                job.update(fields, elapsed_ms=round((monotonic() - start) * 1000, 2))

    def last(self):
        with self._lock:
            return self._last.copy() if self._last else None

    def finish(self):
        self._executor.shutdown(wait=True)
