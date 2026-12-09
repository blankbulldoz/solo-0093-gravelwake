from dataclasses import dataclass

from .errors import RequestError
from .keys import interval


@dataclass(frozen=True, slots=True)
class Erasure:
    lower: str
    upper: str
    sequence: int

    def hides(self, record):
        # A range erase hides earlier revisions inside the half-open interval.
        # Revisions confirmed after the erase stay readable, even in the interval.
        return self.lower <= record.key < self.upper and record.sequence < self.sequence


def parse_erasure(raw):
    if not isinstance(raw, dict) or set(raw) != {"lower", "upper"}:
        raise RequestError("清理须且仅须提供 lower 与 upper")
    lower, upper = interval(raw["lower"], raw["upper"])
    return lower, upper


def hidden(record, erasures):
    return any(erasure.hides(record) for erasure in erasures)
