from dataclasses import dataclass

from .errors import RequestError
from .keys import key

MAX_VALUE_BYTES = 4096


def value_text(value):
    if not isinstance(value, str):
        raise RequestError("值须为文本")
    try:
        size = len(value.encode("utf-8"))
    except UnicodeError as exc:
        raise RequestError("值含无效的 Unicode 字符") from exc
    if size > MAX_VALUE_BYTES:
        raise RequestError("值最多 4096 字节")
    return value


@dataclass(frozen=True, slots=True)
class Record:
    key: str
    sequence: int
    value: str | None

    def disk(self):
        return [self.key, self.sequence, self.value]

    def public(self):
        return {"key": self.key, "sequence": self.sequence, "value": self.value}

    @classmethod
    def load(cls, raw):
        if not isinstance(raw, list) or len(raw) != 3:
            raise ValueError("无效的段记录")
        name, sequence, value = raw
        if type(sequence) is not int or sequence < 1:
            raise ValueError("无效的记录序号")
        return cls(key(name), sequence, value_text(value) if value is not None else None)
