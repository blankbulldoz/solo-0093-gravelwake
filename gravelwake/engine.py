from pathlib import Path
from threading import RLock

from . import wal
from .batch import build_records, parse_batch
from .compaction import combine
from .errors import RequestError, VolumeError
from .image import Image
from .jobs import Jobs
from .layout import new_log
from .ownership import WriterLease
from .paging import page, query_params
from .recovery import mount, reclaim
from .runfile import write_run
from .swap import build_swap, parse_prefixes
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
        published = self._publish_layer(())
        return {"generation": published["generation"], "covered": published["covered"],
                "written": published["written"]}

    def swap(self, raw):
        left, right = parse_prefixes(raw)
        with self._gate:
            self._check()
            sequence = self._head + 1
            # One fixed image decides the whole revision; the gate keeps any
            # concurrent commit either entirely before or entirely after it.
            records = build_swap(self._image(), left, right, sequence)
            try:
                published = self._publish_layer(records)
            except OSError:
                self._poisoned = True
                raise
            return {"sequence": sequence, "generation": published["generation"],
                    "covered": published["covered"], "count": len(records),
                    "tombstones": sum(record.value is None for record in records),
                    "written": published["written"], "run_bytes": published["run_bytes"],
                    "wal_bytes": 0, "prefixes": {"left": left, "right": right}}

    def _publish_layer(self, extra):
        """Durably publish the active layer plus ``extra`` as one covered run.

        The extra records belong to the next sequence and therefore override
        any active-layer record on the same key. Unrelated active keys are
        carried into the run so they remain visible. A fresh empty WAL and an
        atomic catalog replacement make the revision all-or-nothing: a crash
        before publication leaves the old catalog, a crash afterwards opens
        straight into the new state.
        """
        sequence = self._head + 1 if extra else self._head
        merged = {record.key: record for record in self._working.values()}
        for record in extra:
            current = merged.get(record.key)
            if current is None or record.sequence > current.sequence:
                merged[record.key] = record
        run = write_run(self.root, (merged[name] for name in sorted(merged)))
        log = new_log()
        wal.create(self.root / log)
        runs = (*self._runs, run)
        catalog = self._catalog.next(runs=(item.ref for item in runs), log=log, covered=sequence)
        self._publish(catalog, runs)
        self._working.clear()
        self._head = sequence
        self._wal_bytes = 0
        reclaim(self.root, catalog)
        return {"generation": catalog.generation, "covered": catalog.covered,
                "written": run.ref.count, "run_bytes": run.size}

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
