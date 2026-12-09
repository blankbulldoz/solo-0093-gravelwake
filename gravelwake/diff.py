"""两个固定读视图之间的按键差异核对。

差异以两侧有序可见流做归并连接（merge-join）：只保留键序上的当前一条
修订，逐键产出 ``added`` / ``deleted`` / ``revised``。整个过程是流式的，
任何时刻只持有一个页大小的差异行与两侧各一个当前记录，不会把两个视图的
全量键值装进内存，因此 2,400 个 4 KiB 值的卷上额外峰值仍有明确预算。

方向约定：``left`` 为左侧（基准，通常是先固定的读点），``right`` 为右侧
（对照）。仅右侧可见的键为 ``added``，仅左侧可见的键为 ``deleted``，
两侧都可见但修订序号不同（即使值被改回原样）为 ``revised``。调换两侧时
新增与删除自然互换，修订保持修订且左右值互换。
"""
from dataclasses import dataclass
from itertools import islice
from uuid import uuid4

from .errors import RequestError
from .keys import interval, key

KINDS = ("added", "deleted", "revised")
KIND_LABELS = {"added": "新增", "deleted": "删除", "revised": "修订"}
MAX_DIFF_LIMIT = 200
DEFAULT_DIFF_LIMIT = 40
VIEW_TOKEN_LEN = 32


def view_token(value, side):
    if not isinstance(value, str) or len(value) != VIEW_TOKEN_LEN:
        raise RequestError(f"{'左侧' if side == 'left' else '右侧'}固定视图标识无效")
    return value


def validate_diff_params(left, right, lower, upper, after, limit):
    view_token(left, "left")
    view_token(right, "right")
    interval(lower, upper)
    if after is not None:
        key(after)
        if ((lower is not None and after < lower) or
                (upper is not None and after >= upper)):
            raise RequestError("页边界不在读取区间中")
    if type(limit) is not int or not 1 <= limit <= MAX_DIFF_LIMIT:
        raise RequestError("单页须为 1–200 条差异")
    return lower, upper, after, limit


@dataclass(frozen=True, slots=True)
class DiffRow:
    key: str
    kind: str
    left: object | None
    right: object | None

    def public(self):
        left = self.left.public() if self.left is not None else None
        right = self.right.public() if self.right is not None else None
        # 同一侧记录对象在多个兼容字段名下共享，序列化结果一致。
        return {
            "key": self.key,
            "kind": self.kind,
            "change": self.kind,
            "change_type": self.kind,
            "type": self.kind,
            "label": KIND_LABELS[self.kind],
            "left": left,
            "right": right,
            "old": left,
            "new": right,
        }


def iter_diff(left_image, right_image, lower=None, upper=None, after=None):
    """按 ASCII 键序流式产出两侧图像的差异行。

    两个输入都是 ``Image.visible`` 的有序生成器；``after`` 由扫描层的
    键二分边界下推，保证从上次最后一个差异键之后继续，且不依赖调用方
    缓存任何中间结果。
    """
    left_stream = iter(left_image.visible(lower, upper, after))
    right_stream = iter(right_image.visible(lower, upper, after))
    left_record = next(left_stream, None)
    right_record = next(right_stream, None)
    while left_record is not None or right_record is not None:
        if right_record is None or (
                left_record is not None and left_record.key < right_record.key):
            yield DiffRow(left_record.key, "deleted", left_record, None)
            left_record = next(left_stream, None)
        elif left_record is None or right_record.key < left_record.key:
            yield DiffRow(right_record.key, "added", None, right_record)
            right_record = next(right_stream, None)
        else:
            # 同键两侧都可见。修订序号是提交分配的全局单调序号：同一键被
            # 重写回原值也会拿到新序号，因此必须按序号判定修订，而不能只
            # 比较值；值比较作为兜底覆盖任何异常的同序号异值情形。
            if (left_record.sequence != right_record.sequence or
                    left_record.value != right_record.value):
                yield DiffRow(left_record.key, "revised", left_record, right_record)
            left_record = next(left_stream, None)
            right_record = next(right_stream, None)


def count_diff(left_image, right_image, lower=None, upper=None):
    counts = {kind: 0 for kind in KINDS}
    for row in iter_diff(left_image, right_image, lower, upper):
        counts[row.kind] += 1
    counts["all"] = counts["added"] + counts["deleted"] + counts["revised"]
    return counts


def diff_page(left_image, right_image, left_token, right_token,
              lower=None, upper=None, after=None, limit=DEFAULT_DIFF_LIMIT):
    """取一页差异并给出下一页游标，同时流式统计整对读点的完整分类计数。"""
    counts = count_diff(left_image, right_image, lower, upper)
    fetched = list(islice(iter_diff(left_image, right_image, lower, upper, after),
                          limit + 1))
    page_rows = fetched[:limit]
    has_more = len(fetched) > limit
    next_after = page_rows[-1].key if has_more and page_rows else None
    rows = [row.public() for row in page_rows]
    return {
        "left": left_token,
        "right": right_token,
        "left_sequence": left_image.sequence,
        "right_sequence": right_image.sequence,
        "left_generation": left_image.generation,
        "right_generation": right_image.generation,
        "lower": lower,
        "upper": upper,
        "after": after,
        "limit": limit,
        "rows": rows,
        "next_after": next_after,
        "cursor": next_after,
        "counts": counts,
        "total": counts,
    }


class DiffSession:
    __slots__ = ("sid", "left", "right")

    def __init__(self, left, right):
        self.sid = uuid4().hex
        self.left = left
        self.right = right


class DiffSessions:
    """命名的一对读点。会话只记录两个视图标识，不持有图像；每次翻页都
    重新向 ``Views`` 核验两侧，因此视图释放或到期后能指出具体失效侧。"""

    def __init__(self, capacity=32):
        self._sessions = {}
        self._order = []
        self.capacity = capacity

    def create(self, left, right):
        session = DiffSession(left, right)
        self._sessions[session.sid] = session
        self._order.append(session.sid)
        while len(self._order) > self.capacity:
            oldest = self._order.pop(0)
            self._sessions.pop(oldest, None)
        return session

    def get(self, sid):
        session = self._sessions.get(sid)
        if session is None:
            raise RequestError("差异核对会话不存在或已回收", 404)
        return session

    def delete(self, sid):
        session = self.get(sid)
        self._sessions.pop(sid, None)
        if sid in self._order:
            self._order.remove(sid)
        return session
