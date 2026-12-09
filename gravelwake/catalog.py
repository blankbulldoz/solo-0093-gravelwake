import re
from dataclasses import dataclass, replace

from .disk import install
from .encoding import decode, encode
from .erasure import Erasure
from .errors import VolumeError
from .layout import CATALOG, LOG_NAME, RUN_NAME, new_log

_DIGEST = re.compile(r"[a-f0-9]{64}\Z")
_KEY = re.compile(r"[a-zA-Z0-9/._-]{1,96}\Z")


@dataclass(frozen=True, slots=True)
class RunRef:
    name: str
    digest: str
    count: int

    def disk(self):
        return [self.name, self.digest, self.count]


@dataclass(frozen=True, slots=True)
class Catalog:
    generation: int
    covered: int
    log: str
    runs: tuple
    erasures: tuple = ()

    @classmethod
    def initial(cls):
        return cls(0, 0, new_log(), ())

    def next(self, *, runs, log=None, covered=None, erasures=None):
        return replace(self, generation=self.generation + 1, runs=tuple(runs),
                       log=self.log if log is None else log,
                       covered=self.covered if covered is None else covered,
                       erasures=self.erasures if erasures is None else tuple(erasures))

    def _payload(self):
        return encode([1, self.generation, self.covered, self.log,
                       [ref.disk() for ref in self.runs],
                       [[item.lower, item.upper, item.sequence] for item in self.erasures]])

    def store(self, root):
        install(root / CATALOG, lambda stream: stream.write(self._payload()))

    @classmethod
    def load(cls, root):
        try:
            raw = (root / CATALOG).read_bytes()
            catalog = decode(raw)
            if not isinstance(catalog, list) or len(catalog) not in (5, 6):
                raise ValueError("清单结构")
            version, generation, covered, log, refs = catalog[:5]
            markers = catalog[5] if len(catalog) == 6 else []
            if type(version) is not int or version != 1:
                raise ValueError("清单版本")
            if any(type(n) is not int or n < 0 for n in (generation, covered)):
                raise ValueError("清单水位")
            if not LOG_NAME.fullmatch(log) or not isinstance(refs, list):
                raise ValueError("清单文件列表")
            runs = []
            names = set()
            for row in refs:
                if not isinstance(row, list) or len(row) != 3:
                    raise ValueError("段结构")
                name, digest, count = row
                if not RUN_NAME.fullmatch(name) or not _DIGEST.fullmatch(digest):
                    raise ValueError("段描述")
                if type(count) is not int or count < 1 or name in names:
                    raise ValueError("段计数或段标识")
                names.add(name)
                runs.append(RunRef(name, digest, count))
            return cls(generation, covered, log, tuple(runs), _erasures(markers, covered))
        except (TypeError, ValueError, RecursionError) as exc:
            raise VolumeError("catalog-invalid", "卷清单格式无效") from exc


def _erasures(rows, covered):
    if not isinstance(rows, list):
        raise ValueError("区间列表")
    markers = []
    for row in rows:
        if not isinstance(row, list) or len(row) != 3:
            raise ValueError("区间结构")
        lower, upper, sequence = row
        if not isinstance(lower, str) or not _KEY.fullmatch(lower):
            raise ValueError("区间边界")
        if not isinstance(upper, str) or not _KEY.fullmatch(upper):
            raise ValueError("区间边界")
        if lower >= upper:
            raise ValueError("区间边界")
        if type(sequence) is not int or not 1 <= sequence <= covered:
            raise ValueError("区间序号")
        markers.append(Erasure(lower, upper, sequence))
    return tuple(markers)
