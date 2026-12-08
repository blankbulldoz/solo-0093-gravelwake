import re

from .errors import RequestError

_KEY = re.compile(r"[a-zA-Z0-9/._-]{1,96}\Z")


def key(value):
    if not isinstance(value, str) or not _KEY.fullmatch(value):
        raise RequestError("键须为 1–96 个 ASCII 字母、数字或 /._-")
    return value


def interval(lower, upper):
    if lower is not None:
        key(lower)
    if upper is not None:
        key(upper)
    if lower is not None and upper is not None and lower >= upper:
        raise RequestError("起始键须小于结束键")
    return lower, upper
