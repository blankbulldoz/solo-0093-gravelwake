from pathlib import Path
from threading import RLock

from . import wal
from .batch import build_records, parse_batch
from .compaction import combine
from .errors import RequestError, VolumeError
from .faults import armed, pause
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
                    "log": self._catalog.log,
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
            # _compact takes the writer gate around flush/publish itself; the
            # merge output is built outside it so commits continue meanwhile.
            return self._compact()
        except OSError:
            with self._gate:
                self._poisoned = True
            raise

    def _release(self, catalog, checkpoint=None, superseded=()):
        """Retire the WAL and runs the new catalog no longer selects."""
        retired = reclaim(self.root, catalog)
        if checkpoint is not None:
            # The maintenance job has not exited; the catalog already selects
            # only the new live set and the retired entries are gone and synced.
            checkpoint("retired", retired=list(retired),
                       superseded=sorted(set(superseded) - set(retired)),
                       generation=catalog.generation, covered=catalog.covered,
                       **self._live(catalog))
        return retired

    def _prepare(self, kind, checkpoint=None, inputs=None):
        """Durably build the next artifact; publication is left to the caller."""
        if self._poisoned:
            raise VolumeError("reopen-required", "持久状态待确认，请重新打开卷")
        if kind == "flush":
            if not self._working:
                return None
            run = write_run(self.root, (self._working[name] for name in sorted(self._working)))
            log = new_log()
            wal.create(self.root / log)
            runs = (*self._runs, run)
            catalog = self._catalog.next(runs=(item.ref for item in runs),
                                         log=log, covered=self._head)
            superseded = {self._catalog.log}
            window = {"run": run.ref.name, "log": log, "generation": catalog.generation,
                      "covered": catalog.covered, "inputs": [item.ref.name for item in self._runs]}
            result = {"written": run.ref.count}
        else:
            if inputs is None:
                inputs = self._runs
            if not inputs:
                return None
            runs, result = combine(self.root, inputs)
            catalog = self._catalog.next(runs=(item.ref for item in runs))
            superseded = {run.ref.name for run in inputs}
            window = {"runs": [run.ref.name for run in runs],
                      "inputs": [run.ref.name for run in inputs],
                      "generation": catalog.generation, "covered": catalog.covered}
        if checkpoint is not None:
            # Window 1: every new file is durable and synced, the published
            # catalog still names the previous WAL and input run set.
            checkpoint("written", **window)
        return runs, catalog, result, superseded

    def _publish(self, catalog, runs, checkpoint=None, superseded=()):
        # A failed sync after replacement leaves the outcome uncertain.
        try:
            catalog.store(self.root)
        except OSError:
            self._poisoned = True
            raise
        self._catalog = catalog
        self._runs = runs
        if checkpoint is not None:
            # Window 2: the new catalog and WAL/run are synced; the superseded
            # files are all still on disk because retirement has not started.
            checkpoint("published", superseded=sorted(superseded),
                       generation=catalog.generation, covered=catalog.covered,
                       **self._live(catalog))

    @staticmethod
    def _live(catalog):
        return {"log": catalog.log, "runs": [ref.name for ref in catalog.runs]}

    def _flush(self, kind="flush"):
        def checkpoint(window, **facts):
            pause(kind, window, **facts)

        prepared = self._prepare("flush", checkpoint)
        if prepared is None:
            return {"generation": self._catalog.generation, "covered": self._catalog.covered, "written": 0}
        runs, catalog, result, superseded = prepared
        self._publish(catalog, runs, checkpoint, superseded=superseded)
        retired = self._release(catalog, checkpoint, superseded=superseded)
        self._working.clear()
        self._wal_bytes = 0
        return {"generation": catalog.generation, "covered": catalog.covered,
                **result, "retired": retired}

    def _compact(self, kind="compact"):
        def checkpoint(window, **facts):
            pause(kind, window, **facts)

        # Capture the input set inside the writer gate, then merge and write the
        # output outside it so foreground commits continue during the merge.
        with self._gate:
            flushed = self._flush()
            inputs = self._runs
        prepared = self._prepare("compact", checkpoint, inputs=inputs)
        if prepared is None:
            return {**flushed, "input_runs": 0, "output_runs": 0,
                    "input_bytes": 0, "output_bytes": 0}
        runs, catalog, result, superseded = prepared
        with self._gate:
            if self._poisoned:
                raise VolumeError("reopen-required", "持久状态待确认，请重新打开卷")
            self._publish(catalog, runs, checkpoint, superseded=superseded)
            retired = self._release(catalog, checkpoint, superseded=superseded)
        return {**result, "generation": catalog.generation, "covered": catalog.covered,
                "retired": retired}

    def rehearse(self, kind, window):
        """Start the one maintenance job an isolated rehearsal will interrupt.

        The requested kind must match the armed window, so the rehearsal can
        never drift onto a different job than the boundary it declared.
        """
        if armed() != f"{kind}:{window}":
            raise RequestError("演练类型与故障窗口不一致")
        with self._gate:
            self._check()
            if kind == "flush" and not self._working:
                raise RequestError("演练目标作业没有可发布的产物")
            return self._jobs.start(kind, lambda: (
                self._flush(kind=kind) if kind == "flush" else self._compact(kind=kind)))
