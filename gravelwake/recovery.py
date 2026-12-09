from dataclasses import dataclass

from . import wal
from .catalog import Catalog
from .disk import retire
from .errors import VolumeError
from .layout import owned
from .runfile import open_run


@dataclass(frozen=True, slots=True)
class Mounted:
    catalog: Catalog
    runs: tuple
    replay: wal.Replay
    reclaimed: tuple

    def report(self):
        return {"generation": self.catalog.generation, "covered": self.catalog.covered,
                "head": self.replay.sequence, "frames": self.replay.frames,
                "tail_bytes": self.replay.tail_bytes, "orphan_files": len(self.reclaimed),
                "reclaimed": list(self.reclaimed)}


def reclaim(root, catalog):
    """Retire every owned file the catalog no longer selects, syncing each."""
    live = {catalog.log, *(ref.name for ref in catalog.runs)}
    victims = sorted((path for path in root.iterdir()
                      if path.name not in live and owned(path.name) and path.is_file()),
                     key=lambda path: path.name)
    for path in victims:
        retire(path)
    return [path.name for path in victims]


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
    replay = wal.replay(root / catalog.log, catalog.covered)
    if replay.tail_bytes:
        wal.truncate(root / catalog.log, replay.valid_bytes)
    deleted = reclaim(root, catalog)
    return Mounted(catalog, runs, replay, deleted)
