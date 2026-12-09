import re
from dataclasses import dataclass, replace

from .compact_plan import CompactPlan
from .disk import install
from .encoding import decode, encode
from .errors import VolumeError
from .layout import CATALOG, LOG_NAME, RUN_NAME, new_log

_DIGEST = re.compile(r"[a-f0-9]{64}\Z")
VERSION = 2


@dataclass(frozen=True, slots=True)
class RunRef:
    name: str
    digest: str
    count: int

    def disk(self):
        return [self.name, self.digest, self.count]


_UNSET = object()


@dataclass(frozen=True, slots=True)
class Catalog:
    generation: int
    covered: int
    log: str
    runs: tuple
    plan: CompactPlan | None = None

    @classmethod
    def initial(cls):
        return cls(0, 0, new_log(), ())

    def next(self, *, runs, log=None, covered=None, plan=_UNSET):
        return replace(self, generation=self.generation + 1, runs=tuple(runs),
                       log=self.log if log is None else log,
                       covered=self.covered if covered is None else covered,
                       plan=self.plan if plan is _UNSET else plan)

    def store(self, root):
        payload = encode([VERSION, self.generation, self.covered, self.log,
                          [ref.disk() for ref in self.runs],
                          None if self.plan is None else self.plan.disk()])
        install(root / CATALOG, lambda stream: stream.write(payload))

    @classmethod
    def load(cls, root):
        try:
            raw = (root / CATALOG).read_bytes()
            catalog = decode(raw)
            if not isinstance(catalog, list) or len(catalog) not in (5, 6):
                raise ValueError("清单结构")
            version, generation, covered, log, refs = catalog[:5]
            plan_raw = catalog[5] if len(catalog) == 6 else None
            if type(version) is not int or version not in (1, 2):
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
            plan = None
            if version == 2 and plan_raw is not None:
                plan = CompactPlan.load(plan_raw)
                cls._check_plan(plan, names)
            elif plan_raw is not None:
                raise ValueError("旧版清单携带归并计划")
            return cls(generation, covered, log, tuple(runs), plan)
        except (TypeError, ValueError, RecursionError) as exc:
            raise VolumeError("catalog-invalid", "卷清单格式无效") from exc

    @staticmethod
    def _check_plan(plan, run_names):
        # Historical round outputs may already have been reclaimed, so only the
        # live intermediate and the current run list are checked against files.
        for name in plan.processed:
            if not RUN_NAME.fullmatch(name) or name in run_names:
                raise ValueError("归并计划已处理段仍在清单内")
        if plan.intermediate is not None and plan.intermediate not in run_names:
            raise ValueError("归并计划中间段不在清单内")
