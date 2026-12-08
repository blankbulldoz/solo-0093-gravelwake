from dataclasses import dataclass

from .errors import RequestError
from .keys import key
from .records import Record, value_text

MAX_BATCH = 256


@dataclass(frozen=True, slots=True)
class Change:
    key: str
    value: str | None
    expected: int | None


def parse_batch(raw):
    if not isinstance(raw, list) or not 1 <= len(raw) <= MAX_BATCH:
        raise RequestError("每批须含 1–256 个不同键")
    changes = {}
    for row in raw:
        if not isinstance(row, dict) or set(row) - {"key", "value", "delete", "if_seq"}:
            raise RequestError("批次操作含未知字段")
        name = key(row.get("key"))
        if name in changes:
            raise RequestError("同批不能多次操作同一个键")
        delete = row.get("delete", False)
        if type(delete) is not bool or delete == ("value" in row):
            raise RequestError("每条操作须选择写入值或删除")
        expected = row.get("if_seq")
        if expected is not None and (type(expected) is not int or expected < 0):
            raise RequestError("条件修订须为非负整数")
        changes[name] = Change(name, None if delete else value_text(row["value"]), expected)
    return tuple(changes.values())


def build_records(changes, sequence, lookup):
    for change in changes:
        if change.expected is None:
            continue
        current = lookup(change.key)
        visible = current.sequence if current is not None and current.value is not None else 0
        if visible != change.expected:
            raise RequestError("可见修订已变化，整批未提交", 409, key=change.key, actual=visible)
    return tuple(Record(change.key, sequence, change.value) for change in changes)
