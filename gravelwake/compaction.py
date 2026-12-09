from dataclasses import dataclass
from time import monotonic

from .merge import latest_records, retained
from .runfile import write_run


def combine(root, runs):
    output = write_run(root, retained(iter(run.records) for run in runs))
    compacted = (output,) if output else ()
    return compacted, {"input_runs": len(runs), "output_runs": len(compacted),
                       "input_bytes": sum(run.size for run in runs),
                       "output_bytes": output.size if output else 0}


@dataclass(frozen=True, slots=True)
class RoundInputs:
    reused: object | None
    originals: tuple
    drop_tombstones: bool


@dataclass(frozen=True, slots=True)
class RoundOutcome:
    output: object | None
    metrics: dict


def merge_round(root, inputs):
    """Merge the reused intermediate with this round's original runs.

    Timing keeps the reused intermediate separate from the newly folded
    originals so the duty log can show what the window actually re-read.
    """
    reused, originals, drop = inputs.reused, inputs.originals, inputs.drop_tombstones
    streams = [iter(run.records) for run in originals]
    reused_ms = 0.0
    if reused is not None:
        mark = monotonic()
        reused_stream = iter(reused.records)
        reused_ms = round((monotonic() - mark) * 1000, 4)
        streams.insert(0, reused_stream)
    start = monotonic()
    merged = latest_records(streams)
    if not drop:
        output = write_run(root, merged)
    else:
        output = write_run(root, (record for record in merged if record.value is not None))
    merge_ms = round((monotonic() - start) * 1000, 2)
    metrics = {
        "reused_run": None if reused is None else reused.ref.name,
        "reused_records": 0 if reused is None else reused.ref.count,
        "reused_bytes": 0 if reused is None else reused.size,
        "reused_iter_ms": reused_ms,
        "original_runs": [run.ref.name for run in originals],
        "original_records": sum(run.ref.count for run in originals),
        "original_bytes": sum(run.size for run in originals),
        "merge_write_ms": merge_ms,
        "output_run": None if output is None else output.ref.name,
        "output_records": 0 if output is None else output.ref.count,
        "output_bytes": 0 if output is None else output.size,
        "tombstones_dropped": drop,
    }
    return RoundOutcome(output, metrics)
