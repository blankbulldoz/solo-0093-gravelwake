import re
from dataclasses import dataclass, replace

from .disk import install
from .encoding import decode, encode
from .errors import VolumeError
from .layout import CATALOG, LOG_NAME, RUN_NAME, new_log

_DIGEST = re.compile(r"[a-f0-9]{64}\Z")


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

    @classmethod
    def initial(cls):
        return cls(0, 0, new_log(), ())

    def next(self, *, runs, log=None, covered=None):
        return replace(self, generation=self.generation + 1, runs=tuple(runs),
                       log=self.log if log is None else log,
                       covered=self.covered if covered is None else covered)

    def store(self, root):
        payload = encode([1, self.generation, self.covered, self.log,
                          [ref.disk() for ref in self.runs]])
        install(root / CATALOG, lambda stream: stream.write(payload))

    @classmethod
    def load(cls, root):
        try:
            raw = (root / CATALOG).read_bytes()
            catalog = decode(raw)
            if not isinstance(catalog, list) or len(catalog) != 5:
                raise ValueError("清单结构")
            version, generation, covered, log, refs = catalog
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
            return cls(generation, covered, log, tuple(runs))
        except (TypeError, ValueError, RecursionError) as exc:
            raise VolumeError("catalog-invalid", "卷清单格式无效") from exc
