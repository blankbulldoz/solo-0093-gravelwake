from dataclasses import dataclass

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


def mount(root):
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
    runs = tuple(open_run(root, ref, catalog.covered) for ref in catalog.runs)
    replay = wal.replay(root / catalog.log, catalog.covered, catalog.erasures)
    if replay.tail_bytes:
        wal.truncate(root / catalog.log, replay.valid_bytes)
    deleted = reclaim(root, catalog)
    return Mounted(catalog, runs, replay, deleted)
