import fcntl
import os

from .errors import VolumeError


class _Lease:
    def __init__(self, fd):
        self.fd = fd

    def close(self):
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class WriterLease(_Lease):
    def __init__(self, root):
        fd = os.open(root / "writer.lock", os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(fd)
            raise VolumeError("busy", "卷已被另一个进程打开") from exc
        except BaseException:
            os.close(fd)
            raise
        super().__init__(fd)


class ReadLease(_Lease):
    """只读检查使用共享锁：多个检查可并发，写者持独占锁时立即退让。

    检查全程不创建文件，因此没有 writer.lock 时不主动生成它。
    """

    def __init__(self, root):
        lock = root / "writer.lock"
        if not lock.exists():
            super().__init__(None)
            return
        fd = os.open(lock, os.O_RDONLY)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(fd)
            raise VolumeError("busy", "卷已被另一个进程独占打开，只读检查需稍后重试") from exc
        except BaseException:
            os.close(fd)
            raise
        super().__init__(fd)

    def close(self):
        if self.fd is None:
            return
        super().close()
