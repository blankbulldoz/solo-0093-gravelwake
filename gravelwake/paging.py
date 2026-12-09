from itertools import islice

from .encoding import encode
from .errors import RequestError
from .keys import interval, key


def query_params(lower, upper, after, limit, view, budget=None):
    interval(lower, upper)
    if after is not None:
        key(after)
        if view is None:
            raise RequestError("续页须使用已固定的读视图")
        if ((lower is not None and after < lower) or
                (upper is not None and after >= upper)):
            raise RequestError("页边界不在读取区间中")
    if type(limit) is not int or not 1 <= limit <= 200:
        raise RequestError("单页须为 1–200 条")
    if view is not None and (not isinstance(view, str) or len(view) != 32):
        raise RequestError("固定视图标识无效")
    if budget is not None and (type(budget) is not int or budget < 1):
        raise RequestError("响应字节预算须为正整数")


def _result(image, rows, next_after):
    return {"sequence": image.sequence, "generation": image.generation,
            "rows": rows, "next_after": next_after}


def _too_large(message, after, required, budget, record=None):
    details = {"code": "budget-exceeded", "after": after,
               "required_bytes": required, "budget": budget}
    if record is not None:
        details["key"] = record
    return RequestError(message, 413, **details)


def page(image, lower, upper, after, limit, budget=None):
    if budget is None:
        records = list(islice(image.visible(lower, upper, after), limit + 1))
        return _result(image, [record.public() for record in records[:limit]],
                       records[limit - 1].key if len(records) > limit else None)
    # Read one past the row limit so the last page can still report a
    # continuation cursor or the end of the range.
    records = list(islice(image.visible(lower, upper, after), limit + 1))
    rows = [record.public() for record in records]
    if not rows:
        size = len(encode(_result(image, [], None)))
        if size > budget:
            raise _too_large("响应字节预算不足以返回空页", after, size, budget)
        return _result(image, [], None)
    # The wire body is this encoder's ASCII JSON.  With separators (",", ":"),
    # a page costs the empty-page envelope plus each row encoding plus one
    # comma per gap.  This counts the very bytes that go out, so quotes,
    # newlines and non-ASCII values are not undercounted.
    envelope = len(encode(_result(image, [], None)))
    row_bytes = [len(encode(row)) for row in rows]
    accepted = None
    used = 0
    for count in range(1, min(limit, len(records)) + 1):
        more = len(records) > count
        next_after = records[count - 1].key if more else None
        used += row_bytes[count - 1] + (1 if count > 1 else 0)
        size = envelope + used
        if next_after is not None:
            # The envelope's null cursor is 4 bytes; a JSON string cursor costs
            # its quotes plus any escapes, which encode() gives exactly.
            size += len(encode(next_after)) - len(encode(None))
        if size > budget:
            if accepted is None:
                # A lone record that cannot fit is reported so a larger budget
                # can retry from the same `after` position.
                raise _too_large("单条记录超出响应字节预算", after, size, budget,
                                 rows[0]["key"])
            # The boundary record does not fit; `accepted` already ends on the
            # previous key, so the next page resumes at the same record.
            return accepted
        accepted = _result(image, rows[:count], next_after)
    return accepted
