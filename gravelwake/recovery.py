from dataclasses import dataclass
from time import monotonic

from . import wal
from .catalog import Catalog
from .disk import sync_directory
from .errors import VolumeError
from .layout import CATALOG, owned
from .runfile import open_run


@dataclass(frozen=True, slots=True)
class Mounted:
    catalog: Catalog
    runs: tuple
    replay: wal.Replay
    reclaimed: int
    mount_ms: float

    def report(self):
        return {"generation": self.catalog.generation, "covered": self.catalog.covered,
                "head": self.replay.sequence, "frames": self.replay.frames,
                "tail_bytes": self.replay.tail_bytes, "orphan_files": self.reclaimed,
                "mount_ms": round(self.mount_ms, 2)}


def reclaim(root, catalog):
    live = {catalog.log, CATALOG, *(ref.name for ref in catalog.runs)}
    deleted = 0
    for path in root.iterdir():
        if path.name not in live and owned(path.name) and path.is_file():
            path.unlink()
            deleted += 1
    if deleted:
        sync_directory(root)
    return deleted


def _check_plan_files(catalog):
    plan = catalog.plan
    if plan is None:
        return
    run_names = [ref.name for ref in catalog.runs]
    if plan.intermediate is not None:
        if not run_names or run_names[0] != plan.intermediate:
            raise VolumeError("catalog-invalid", "归并中间段须位于清单首位")
        pending = run_names[1:]
    else:
        pending = run_names
    if any(name in plan.processed for name in pending):
        raise VolumeError("catalog-invalid", "待处理段被标记为已归并")


def mount(root):
    started = monotonic()
    try:
        catalog = Catalog.load(root)
    except FileNotFoundError:
        # A new mount requires an empty volume. Interrupted first publication can
        # retain an empty WAL or staging file, but never an acknowledged batch.
        for path in root.iterdir():
            if path.name == "writer.lock" or path.name.startswith(".gw-stage-"):
                continue
            if not (path.name.startswith("log-") and owned(path.name) and path.stat().st_size == 0):
                raise VolumeError("catalog-missing", "卷非空且缺少清单")
        catalog = Catalog.initial()
        wal.create(root / catalog.log)
        catalog.store(root)
    _check_plan_files(catalog)
    runs = tuple(open_run(root, ref, catalog.covered) for ref in catalog.runs)
    replay = wal.replay(root / catalog.log, catalog.covered)
    if replay.tail_bytes:
        wal.truncate(root / catalog.log, replay.valid_bytes)
    deleted = reclaim(root, catalog)
    return Mounted(catalog, runs, replay, deleted, round((monotonic() - started) * 1000, 2))
