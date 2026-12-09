from dataclasses import dataclass

from . import wal
from .catalog import Catalog
from .disk import sync_directory
from .errors import VolumeError
from .inspection import REFUSED, inspect, load_handoff, require_same_basis
from .layout import owned


@dataclass(frozen=True, slots=True)
class Applied:
    truncated_bytes: int
    reclaimed: int


@dataclass(frozen=True, slots=True)
class Mounted:
    catalog: Catalog
    runs: tuple
    replay: wal.Replay
    reclaimed: int

    def report(self):
        return {"generation": self.catalog.generation, "covered": self.catalog.covered,
                "head": self.replay.sequence, "frames": self.replay.frames,
                "tail_bytes": self.replay.tail_bytes, "orphan_files": self.reclaimed}


def reclaim(root, catalog):
    live = {catalog.log, *(ref.name for ref in catalog.runs)}
    deleted = 0
    for path in root.iterdir():
        if path.name not in live and owned(path.name) and path.is_file():
            path.unlink()
            deleted += 1
    if deleted:
        sync_directory(root)
    return deleted


def apply_finding(root, document):
    """依据已交接的检查结果执行清理；先复查，依据失效则原样保全卷。"""
    handoff = load_handoff(document)
    finding = inspect(root, shared_lock=False)
    require_same_basis(handoff, finding)
    truncated = 0
    replay = finding.replay
    if replay.tail_bytes:
        wal.truncate(root / finding.catalog.log, replay.valid_bytes)
        truncated = replay.tail_bytes
    deleted = reclaim(root, finding.catalog)
    return Applied(truncated, deleted), finding


def _bootstrap(root):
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


def mount(root):
    try:
        Catalog.load(root)
    except FileNotFoundError:
        _bootstrap(root)
    finding = inspect(root, shared_lock=False)
    if finding.state == REFUSED:
        raise finding.error
    replay = finding.replay
    if replay.tail_bytes:
        wal.truncate(root / finding.catalog.log, replay.valid_bytes)
    deleted = reclaim(root, finding.catalog)
    return Mounted(finding.catalog, finding.runs, replay, deleted)
