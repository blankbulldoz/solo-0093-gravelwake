from pathlib import Path
from threading import RLock

from . import wal
from .batch import build_records, parse_batch
from .compaction import combine
from .diff import (DiffSessions, count_diff, diff_page, validate_diff_params)
from .errors import RequestError, VolumeError
from .image import Image
from .jobs import Jobs
from .layout import new_log
from .ownership import WriterLease
from .paging import page, query_params
from .recovery import mount, reclaim
from .runfile import write_run
from .views import Views


class Volume:
    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._lease = WriterLease(self.root)
        try:
            mounted = mount(self.root)
        except BaseException:
            self._lease.close()
            raise
        self._gate = RLock()
        self._jobs = Jobs()
        self._views = Views()
        self._diffs = DiffSessions()
        self._poisoned = False
        self._closing = False
        self._catalog = mounted.catalog
        self._runs = mounted.runs
        self._head = mounted.replay.sequence
        self._working = mounted.replay.active
        self._wal_bytes = mounted.replay.valid_bytes
        self.recovery = mounted.report()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        with self._gate:
            self._closing = True
        self._jobs.finish()
        with self._gate:
            self._lease.close()

    def _check(self):
        if self._poisoned:
            raise VolumeError("reopen-required", "持久状态待确认，请重新打开卷")
        if self._closing:
            raise VolumeError("closed", "卷正在关闭")

    def _lookup(self, key):
        current = self._working.get(key)
        if current is not None:
            return current
        candidates = (run.find(key) for run in self._runs)
        return max((row for row in candidates if row is not None),
                   key=lambda row: row.sequence, default=None)

    def commit(self, raw):
        changes = parse_batch(raw)
        with self._gate:
            self._check()
            sequence = self._head + 1
            records = build_records(changes, sequence, self._lookup)
            try:
                size = wal.append(self.root / self._catalog.log, sequence, records)
            except OSError:
                self._poisoned = True
                raise
            self._working.update((record.key, record) for record in records)
            self._head = sequence
            self._wal_bytes += size
            return {"sequence": sequence, "count": len(records), "wal_bytes": size}

    def _image(self):
        return Image.capture(self._head, self._catalog.generation, self._runs, self._working)

    def pin(self):
        with self._gate:
            self._check()
            return self._views.pin(self._image())

    def release(self, token):
        with self._gate:
            self._check()
            self._views.release(token)

    def scan(self, lower=None, upper=None, after=None, limit=40, view=None):
        query_params(lower, upper, after, limit, view)
        with self._gate:
            self._check()
            image = self._views.get(view) if view is not None else self._image()
        return page(image, lower, upper, after, limit)

    def _view_image(self, token, side):
        try:
            return self._views.get(token)
        except RequestError as exc:
            label = "左侧（第一个指定视图）" if side == "left" else "右侧（第二个指定视图）"
            raise RequestError(
                f"{label}已释放、到期或随进程重启失效，无法从原位置继续这对读点的差异核对",
                410, side=side, side_label=("左侧" if side == "left" else "右侧"),
                view=token) from exc

    def diff(self, left=None, right=None, lower=None, upper=None,
             after=None, limit=40):
        validate_diff_params(left, right, lower, upper, after, limit)
        with self._gate:
            self._check()
            left_image = self._view_image(left, "left")
            right_image = self._view_image(right, "right")
        # 两个图像都是不可变快照；归并连接在锁外流式进行，不阻塞提交。
        return diff_page(left_image, right_image, left, right,
                         lower, upper, after, limit)

    def diff_payload(self, payload):
        aliases = {"a": "left", "l": "left", "view_left": "left", "left_view": "left",
                   "b": "right", "r": "right", "view_right": "right", "right_view": "right"}
        allowed = {"left", "right", "lower", "upper", "after", "limit", *aliases}
        if not isinstance(payload, dict) or set(payload) - allowed:
            raise RequestError("差异请求含未知字段或格式无效")
        params = dict(payload)
        for alias, canonical in aliases.items():
            if alias in params and canonical not in params:
                params[canonical] = params[alias]
        return self.diff(params.get("left"), params.get("right"),
                         lower=params.get("lower"), upper=params.get("upper"),
                         after=params.get("after"), limit=params.get("limit", 40))

    def diff_session_create(self, left, right):
        validate_diff_params(left, right, None, None, None, 40)
        with self._gate:
            self._check()
            left_image = self._view_image(left, "left")
            right_image = self._view_image(right, "right")
            session = self._diffs.create(left, right)
            counts = count_diff(left_image, right_image)
        return {"diff": session.sid, "id": session.sid, "session": session.sid,
                "left": left, "right": right,
                "left_sequence": left_image.sequence,
                "right_sequence": right_image.sequence,
                "left_generation": left_image.generation,
                "right_generation": right_image.generation,
                "counts": counts, "total": counts}

    def diff_session_page(self, sid, lower=None, upper=None, after=None, limit=40):
        with self._gate:
            self._check()
            session = self._diffs.get(sid)
            left, right = session.left, session.right
            validate_diff_params(left, right, lower, upper, after, limit)
            left_image = self._view_image(left, "left")
            right_image = self._view_image(right, "right")
        result = diff_page(left_image, right_image, left, right,
                           lower, upper, after, limit)
        result["session"] = sid
        return result

    def diff_session_delete(self, sid):
        with self._gate:
            self._check()
            self._diffs.delete(sid)
        return {"released": True, "diff": sid}

    def status(self):
        with self._gate:
            self._check()
            return {"head": self._head, "generation": self._catalog.generation,
                    "covered": self._catalog.covered, "wal_bytes": self._wal_bytes,
                    "active_count": len(self._working), "runs": [r.public() for r in self._runs],
                    "views": self._views.list(), "job": self._jobs.last(), "recovery": self.recovery}

    def start(self, kind):
        if kind not in ("flush", "compact"):
            raise RequestError("维护操作须为落盘或归并")
        with self._gate:
            self._check()
            return self._jobs.start(kind, lambda: self._maintain(kind))

    def _maintain(self, kind):
        try:
            if kind == "flush":
                with self._gate:
                    return self._flush()
            return self._compact()
        except OSError:
            with self._gate:
                self._poisoned = True
            raise

    def _publish(self, catalog, runs):
        # A failed sync after replacement leaves the outcome uncertain.
        try:
            catalog.store(self.root)
        except OSError:
            self._poisoned = True
            raise
        self._catalog = catalog
        self._runs = runs

    def _flush(self):
        if self._poisoned:
            raise VolumeError("reopen-required", "持久状态待确认，请重新打开卷")
        if not self._working:
            return {"generation": self._catalog.generation, "covered": self._catalog.covered, "written": 0}
        run = write_run(self.root, (self._working[name] for name in sorted(self._working)))
        log = new_log()
        wal.create(self.root / log)
        runs = (*self._runs, run)
        catalog = self._catalog.next(runs=(item.ref for item in runs), log=log, covered=self._head)
        self._publish(catalog, runs)
        self._working.clear()
        self._wal_bytes = 0
        reclaim(self.root, catalog)
        return {"generation": catalog.generation, "covered": catalog.covered, "written": run.ref.count}

    def _compact(self):
        with self._gate:
            self._flush()
            inputs = self._runs
        if not inputs:
            return {"input_runs": 0, "output_runs": 0, "input_bytes": 0, "output_bytes": 0}
        runs, result = combine(self.root, inputs)
        with self._gate:
            if self._poisoned:
                raise VolumeError("reopen-required", "持久状态待确认，请重新打开卷")
            catalog = self._catalog.next(runs=(item.ref for item in runs))
            self._publish(catalog, runs)
            reclaim(self.root, catalog)
        return {**result, "generation": catalog.generation, "covered": catalog.covered}
