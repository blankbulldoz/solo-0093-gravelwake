from itertools import islice

from .errors import RequestError
from .keys import interval, key


def query_params(lower, upper, after, limit, view):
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


def page(image, lower, upper, after, limit):
    records = list(islice(image.visible(lower, upper, after), limit + 1))
    return {"sequence": image.sequence, "generation": image.generation,
            "rows": [record.public() for record in records[:limit]],
            "next_after": records[limit - 1].key if len(records) > limit else None}
