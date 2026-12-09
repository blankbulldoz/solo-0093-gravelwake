from .merge import retained
from .runfile import write_run


def combine(root, runs, erasures=()):
    output = write_run(root, retained((iter(run.records) for run in runs), erasures))
    compacted = (output,) if output else ()
    return compacted, {"input_runs": len(runs), "output_runs": len(compacted),
                       "input_bytes": sum(run.size for run in runs),
                       "output_bytes": output.size if output else 0}
