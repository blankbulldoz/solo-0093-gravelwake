from heapq import merge
from itertools import groupby
from operator import attrgetter

from .erasure import hidden

KEY = attrgetter("key")
SEQUENCE = attrgetter("sequence")


def latest(streams):
    ordered = merge(*streams, key=KEY)
    for _, group in groupby(ordered, key=KEY):
        yield max(group, key=SEQUENCE)


def retained(streams, erasures=()):
    # A compaction over the complete covered set may suppress its tombstones and
    # the revisions hidden by a confirmed range erase. A revision confirmed after
    # the erase sorts after its boundary and always survives.
    for record in latest(streams):
        if record.value is not None and not hidden(record, erasures):
            yield record
