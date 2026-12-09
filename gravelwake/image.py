from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from itertools import islice

from .erasure import hidden
from .merge import latest


@dataclass(frozen=True, slots=True)
class Image:
    sequence: int
    generation: int
    runs: tuple
    keys: tuple
    active: tuple
    erasures: tuple

    @classmethod
    def capture(cls, sequence, generation, runs, working, erasures=()):
        keys = tuple(sorted(working))
        return cls(sequence, generation, runs, keys, tuple(working[name] for name in keys),
                   tuple(erasures))

    def visible(self, lower, upper, after):
        start = bisect_left(self.keys, lower) if lower is not None else 0
        if after is not None:
            start = max(start, bisect_right(self.keys, after))
        stop = bisect_left(self.keys, upper) if upper is not None else len(self.keys)
        streams = [islice(self.active, start, max(stop, start))]
        streams.extend(run.scan(lower, upper, after) for run in self.runs)
        return (record for record in latest(streams)
                if record.value is not None and not hidden(record, self.erasures))
