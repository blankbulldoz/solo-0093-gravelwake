from pathlib import Path
from threading import RLock

from . import wal
from .batch import build_records, parse_batch
from .compact_plan import DEFAULT_ROUND_LIMIT, CompactPlan, RoundRecord
from .compaction import RoundInputs, combine, merge_round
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

    def _plan_status(self):
        plan = self._catalog.plan
        if plan is None:
            return None
        pending = self._pending_originals()
        public = plan.public()
        public["pending"] = [run.ref.name for run in pending]
        public["pending_at_least"] = len(pending)
        public["pending_count"] = len(pending)
        return public

    def status(self):
        with self._gate:
            self._check()
            return {"head": self._head, "generation": self._catalog.generation,
                    "covered": self._catalog.covered, "wal_bytes": self._wal_bytes,
                    "active_count": len(self._working), "runs": [r.public() for r in self._runs],
                    "views": self._views.list(), "job": self._jobs.last(),
                    "compaction": self._plan_status(), "recovery": self.recovery}

    def start(self, kind, payload=None):
        if kind not in ("flush", "compact", "compact-start", "compact-step"):
            raise RequestError("维护操作须为落盘或归并")
        with self._gate:
            self._check()
            return self._jobs.start(kind, lambda: self._maintain(kind, payload))

    def _maintain(self, kind, payload):
        try:
            if kind == "flush":
                with self._gate:
                    return self._flush()
            if kind == "compact":
                return self._compact()
            if kind == "compact-start":
                with self._gate:
                    return self._compact_start(payload)
            return self._compact_step(payload)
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
        if self._catalog.plan is not None and not self._catalog.plan.done:
            raise RequestError("分轮归并进行中，请先推进或完成本轮归并再落盘", 409)
        return self._flush_locked()

    def _flush_locked(self):
        # Internal use by maintenance steps: foreground commits accumulated in
        # the working layer become a new pending original run inside the plan.
        if not self._working:
            return {"generation": self._catalog.generation,
                    "covered": self._catalog.covered, "written": 0}
        run = write_run(self.root, (self._working[name] for name in sorted(self._working)))
        log = new_log()
        wal.create(self.root / log)
        runs = (*self._runs, run)
        catalog = self._catalog.next(runs=(item.ref for item in runs), log=log, covered=self._head)
        self._publish(catalog, runs)
        self._working.clear()
        self._wal_bytes = 0
        reclaim(self.root, catalog)
        return {"generation": catalog.generation, "covered": catalog.covered,
                "written": run.ref.count}

    def _compact(self):
        with self._gate:
            if self._catalog.plan is not None and not self._catalog.plan.done:
                raise RequestError("分轮归并进行中，全量归并会使计划失效；请先推进完成", 409)
            self._flush_locked()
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

    # ----- 分轮增量归并 -------------------------------------------------

    def _pending_originals(self):
        plan = self._catalog.plan
        if plan is None or plan.intermediate is None:
            return self._runs
        return self._runs[1:]

    def _compact_start(self, payload=None):
        if self._catalog.plan is not None and not self._catalog.plan.done:
            raise RequestError("已有分轮归并计划，请逐轮推进", 409)
        limit = DEFAULT_ROUND_LIMIT
        if payload is not None:
            raw = payload.get("limit", DEFAULT_ROUND_LIMIT)
            if type(raw) is not int or not 1 <= raw <= 256:
                raise RequestError("每轮纳入段数须为 1–256 的整数")
            limit = raw
        self._flush_locked()
        if not self._runs:
            raise RequestError("卷上没有可归并的不可变段")
        plan = CompactPlan.start(limit)
        catalog = self._catalog.next(runs=(item.ref for item in self._runs), plan=plan)
        self._publish(catalog, self._runs)
        return {"started": True, "limit": limit, "generation": catalog.generation,
                "originals": [run.ref.name for run in self._runs],
                "pending": len(self._runs)}

    def _compact_step(self, payload=None):
        wanted = None
        if payload is not None and "runs" in payload:
            raw = payload["runs"]
            if not isinstance(raw, list) or not raw or \
                    any(not isinstance(name, str) for name in raw):
                raise RequestError("本轮段名须为非空数组")
            wanted = tuple(raw)
        with self._gate:
            plan = self._catalog.plan
            if plan is None or plan.done:
                raise RequestError("没有进行中的分轮归并计划，请先开启", 409)
            self._flush_locked()
            catalog = self._catalog
            runs = self._runs
            pending = self._pending_originals()
            by_name = {run.ref.name: run for run in pending}
            chosen_names = self._select_runs(plan, wanted, by_name)
            chosen = tuple(by_name[name] for name in chosen_names)
            reused = runs[0] if plan.intermediate is not None else None
            remaining = tuple(run for run in pending if run.ref.name not in chosen_names)
            drop = not remaining
            inputs = RoundInputs(reused, chosen, drop)
        outcome = merge_round(self.root, inputs)
        with self._gate:
            if self._poisoned:
                raise VolumeError("reopen-required", "持久状态待确认，请重新打开卷")
            plan = self._catalog.plan
            record = RoundRecord(round=len(plan.rounds) + 1, processed=chosen_names,
                                 reused=None if reused is None else reused.ref.name,
                                 output=None if outcome.output is None else outcome.output.ref.name,
                                 drop_tombstones=drop)
            if drop:
                new_runs = (outcome.output,) if outcome.output is not None else ()
                new_plan = None
            else:
                new_runs = (outcome.output, *remaining)
                new_plan = CompactPlan(
                    limit=plan.limit,
                    processed=(*plan.processed, *chosen_names),
                    intermediate=outcome.output.ref.name,
                    rounds=(*plan.rounds, record),
                    done=False)
            catalog = self._catalog.next(
                runs=(item.ref for item in new_runs), plan=new_plan)
            self._publish(catalog, new_runs)
            reclaim(self.root, catalog)
        return {"round": record.round, "processed": list(chosen_names),
                "final_round": drop, "plan_cleared": drop,
                "generation": catalog.generation, "covered": catalog.covered,
                "metrics": outcome.metrics,
                "pending_after": [run.ref.name for run in remaining]}

    @staticmethod
    def _select_runs(plan, wanted, by_name):
        names = tuple(by_name)
        if wanted is None:
            return names[:plan.limit]
        if len(wanted) > plan.limit:
            raise RequestError(f"本轮最多纳入 {plan.limit} 个原始段", 409)
        if len(set(wanted)) != len(wanted):
            raise RequestError("本轮段名重复")
        unknown = [name for name in wanted if name not in by_name]
        if unknown:
            raise RequestError(f"段不可选或已处理：{','.join(unknown)}", 409)
        return wanted
