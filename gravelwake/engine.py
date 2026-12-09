from pathlib import Path
from threading import RLock

from . import wal
from .batch import build_records, parse_batch
from .compaction import combine
from .erasure import Erasure, hidden, parse_erasure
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
        self._poisoned = False
        self._closing = False
        self._catalog = mounted.catalog
        self._runs = mounted.runs
        self._head = mounted.replay.sequence
        self._working = mounted.replay.active
        self._erasures = list(mounted.replay.erasures)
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
        rows = [self._working[key]] if key in self._working else []
        rows.extend(run.find(key) for run in self._runs if run.find(key) is not None)
        if not rows:
            return None
        row = max(rows, key=lambda item: item.sequence)
        if row.value is not None and hidden(row, self._erasures):
            return None
        return row

    def _current_revisions(self, lower, upper):
        # Winning revision per key in the half-open interval, before the erase.
        rows = [record for record in self._working.values() if lower <= record.key < upper]
        for run in self._runs:
            rows.extend(run.scan(lower, upper, None))
        chosen = {}
        for record in rows:
            current = chosen.get(record.key)
            if current is None or record.sequence > current.sequence:
                chosen[record.key] = record
        return chosen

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

    def erase(self, raw):
        lower, upper = parse_erasure(raw)
        with self._gate:
            self._check()
            sequence = self._head + 1
            erasure = Erasure(lower, upper, sequence)
            erased = 0
            for record in self._current_revisions(lower, upper).values():
                if record.value is not None and not hidden(record, self._erasures):
                    erased += 1
            try:
                size = wal.append(self.root / self._catalog.log, sequence, (), erasure)
            except OSError:
                self._poisoned = True
                raise
            self._erasures.append(erasure)
            self._head = sequence
            self._wal_bytes += size
            return {"sequence": sequence, "removed": erased, "wal_bytes": size}

    def _image(self):
        return Image.capture(self._head, self._catalog.generation, self._runs, self._working,
                             self._erasures)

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
                    "active_count": len(self._working), "erasures": len(self._erasures),
                    "runs": [r.public() for r in self._runs],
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
        unsaved = [item for item in self._erasures if item.sequence > self._catalog.covered]
        if not self._working and not unsaved:
            return {"generation": self._catalog.generation, "covered": self._catalog.covered, "written": 0}
        run = write_run(self.root, (self._working[name] for name in sorted(self._working)))
        log = new_log()
        wal.create(self.root / log)
        runs = (*self._runs, run) if run is not None else self._runs
        catalog = self._catalog.next(runs=(item.ref for item in runs), log=log,
                                     covered=self._head, erasures=self._erasures)
        self._publish(catalog, runs)
        self._working.clear()
        self._wal_bytes = 0
        reclaim(self.root, catalog)
        written = run.ref.count if run is not None else 0
        return {"generation": catalog.generation, "covered": catalog.covered, "written": written}

    def _compact(self):
        with self._gate:
            self._flush()
            inputs = self._runs
            erasures = tuple(self._erasures)
        if not inputs:
            return {"input_runs": 0, "output_runs": 0, "input_bytes": 0, "output_bytes": 0}
        runs, result = combine(self.root, inputs, erasures)
        with self._gate:
            if self._poisoned:
                raise VolumeError("reopen-required", "持久状态待确认，请重新打开卷")
            # Compaction applied the whole covered set, so no covered erase marker
            # remains published. Erases confirmed after the flush live only in the
            # current WAL and are replayed from the covered boundary; they must not
            # appear in the catalog ahead of that boundary.
            pending = [item for item in self._erasures if item.sequence > self._catalog.covered]
            catalog = self._catalog.next(runs=(item.ref for item in runs), erasures=())
            self._publish(catalog, runs)
            self._erasures = pending
            reclaim(self.root, catalog)
        return {**result, "generation": catalog.generation, "covered": catalog.covered}
