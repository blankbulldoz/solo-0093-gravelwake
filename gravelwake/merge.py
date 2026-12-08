from heapq import merge
from itertools import groupby
from operator import attrgetter

KEY = attrgetter("key")
SEQUENCE = attrgetter("sequence")


def latest(streams):
    ordered = merge(*streams, key=KEY)
    for _, group in groupby(ordered, key=KEY):
        yield max(group, key=SEQUENCE)


def retained(streams):
    # A compaction over the complete covered set may suppress its tombstones.
    for record in latest(streams):
        if record.value is not None:
            yield record
