import hashlib
from dataclasses import dataclass

from . import wal
from .catalog import Catalog
from .errors import VolumeError
from .layout import CATALOG, owned
from .ownership import ReadLease
from .runfile import open_run

HANDOFF_SCHEMA = "gravelwake-handoff/1"
OPENABLE = "openable"
REFUSED = "refused"
EMPTY = "empty"


@dataclass(frozen=True, slots=True)
class Finding:
    state: str
    catalog: Catalog | None
    runs: tuple
    replay: wal.Replay | None
    reclaimable: tuple
    manifest: tuple
    error: VolumeError | None = None

    def handoff(self):
        catalog = None
        if self.catalog is not None:
            catalog = {"generation": self.catalog.generation, "covered": self.catalog.covered,
                       "log": self.catalog.log,
                       "runs": [ref.disk() for ref in self.catalog.runs]}
        replay = None
        if self.replay is not None:
            replay = {"head": self.replay.sequence, "frames": self.replay.frames,
                      "valid_bytes": self.replay.valid_bytes, "tail_bytes": self.replay.tail_bytes,
                      "pending": [record.public() for record in sorted(
                          self.replay.active.values(), key=lambda item: (item.sequence, item.key))]}
        return {"schema": HANDOFF_SCHEMA, "state": self.state, "catalog": catalog,
                "replay": replay, "reclaimable": list(self.reclaimable),
                "manifest": list(self.manifest),
                "error": None if self.error is None else
                {"code": self.error.code, "message": str(self.error)}}


def digest_file(path):
    summary = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            summary.update(chunk)
    return summary.hexdigest()


def project_manifest(root):
    """卷内项目文件的名称、字节数和内容摘要；不含运行期 writer.lock。"""
    entries = []
    for path in sorted(root.iterdir(), key=lambda item: item.name):
        if not path.is_file() or path.name == "writer.lock":
            continue
        if path.name != CATALOG and not owned(path.name):
            continue
        entries.append({"name": path.name, "bytes": path.stat().st_size,
                        "digest": digest_file(path)})
    return tuple(entries)


def _bootstrap_allowed(root):
    # 与首次发布中断后允许的遗留物一致，整个判定只读。
    for path in root.iterdir():
        if path.name == "writer.lock" or path.name.startswith(".gw-stage-"):
            continue
        if not (path.name.startswith("log-") and owned(path.name) and path.stat().st_size == 0):
            raise VolumeError("catalog-missing", "卷非空且缺少清单")


def inspect(root, *, shared_lock=True):
    """只读打开检查：不创建、不改写、不删除任何卷文件。"""
    lease = ReadLease(root) if shared_lock else None
    try:
        files = project_manifest(root)
        try:
            catalog = Catalog.load(root)
        except FileNotFoundError:
            _bootstrap_allowed(root)
            return Finding(EMPTY, None, (), None, (), files)
        runs = ()
        replay = None
        error = None
        try:
            runs = tuple(open_run(root, ref, catalog.covered) for ref in catalog.runs)
            replay = wal.replay(root / catalog.log, catalog.covered)
        except VolumeError as exc:
            error = exc
        live = {CATALOG, catalog.log, *(ref.name for ref in catalog.runs)}
        reclaimable = tuple(item for item in files if item["name"] not in live)
        state = REFUSED if error is not None else OPENABLE
        return Finding(state, catalog, runs, replay, reclaimable, files, error)
    finally:
        if lease is not None:
            lease.close()


def load_handoff(document):
    if not isinstance(document, dict) or document.get("schema") != HANDOFF_SCHEMA:
        raise VolumeError("handoff-invalid", "交接依据格式或代次不受支持")
    required = {"schema", "state", "catalog", "replay", "reclaimable", "manifest", "error"}
    if set(document) != required or document["state"] not in (OPENABLE, REFUSED, EMPTY):
        raise VolumeError("handoff-invalid", "交接依据字段不完整")
    if not isinstance(document["manifest"], list) or not isinstance(document["reclaimable"], list):
        raise VolumeError("handoff-invalid", "交接依据清单无效")
    return document


def _same_entries(expected, current):
    if len(expected) != len(current):
        return False
    return all(left == right for left, right in zip(expected, current))


def require_same_basis(document, finding):
    """重新检查后逐项比对交接依据；任一漂移都判定依据失效，调用方不得改盘。"""
    if finding.state != OPENABLE:
        raise VolumeError("basis-stale", "检查依据已失效：卷当前无法通过打开校验")
    if not _same_entries(document["manifest"], finding.manifest):
        raise VolumeError("basis-stale", "检查依据已失效：卷内文件名、大小或内容摘要与交接时不一致")
    saved = document["catalog"]
    catalog = finding.catalog
    if (saved["generation"] != catalog.generation or saved["covered"] != catalog.covered
            or saved["log"] != catalog.log
            or saved["runs"] != [ref.disk() for ref in catalog.runs]):
        raise VolumeError("basis-stale", "检查依据已失效：清单水位、WAL 或段列表已变化")
    if not _same_entries(document["reclaimable"], finding.reclaimable):
        raise VolumeError("basis-stale", "检查依据已失效：可回收文件集合已变化")
    replay = finding.replay
    saved_replay = document["replay"]
    if (saved_replay["head"] != replay.sequence
            or saved_replay["frames"] != replay.frames
            or saved_replay["valid_bytes"] != replay.valid_bytes
            or saved_replay["tail_bytes"] != replay.tail_bytes):
        raise VolumeError("basis-stale", "检查依据已失效：WAL 可重放边界已变化")
