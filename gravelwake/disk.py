import os
import tempfile
from pathlib import Path


def sync_directory(root):
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def install(path, write):
    fd, scratch = tempfile.mkstemp(prefix=".gw-stage-", dir=path.parent)
    temporary = Path(scratch)
    try:
        with os.fdopen(fd, "wb") as stream:
            write(stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def retire(path):
    """Remove a superseded file, then sync its directory entry."""
    path.unlink()
    sync_directory(path.parent)
