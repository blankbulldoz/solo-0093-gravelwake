from .errors import RequestError
from .keys import key
from .records import Record


def parse_prefixes(raw):
    if not isinstance(raw, dict) or set(raw) != {"left", "right"}:
        raise RequestError("交换请求须且仅须给出 left、right 两个前缀")
    left = key(raw["left"])
    right = key(raw["right"])
    if left == right:
        raise RequestError("两个前缀相同，拒绝交换")
    if left.startswith(right) or right.startswith(left):
        raise RequestError("两个前缀存在包含关系，拒绝交换")
    return left, right


def _under(name, prefix):
    return name.startswith(prefix)


def build_swap(image, left, right, sequence):
    """Build the single revision that swaps every live key under two prefixes.

    Live keys (tombstones suppressed) are read from one fixed image, so the
    whole swap is decided on one read state. Each moved value keeps its
    suffix; a suffix living on only one side becomes a tombstone at the
    origin so its old value cannot reappear from an older layer.
    """
    left_live, right_live = {}, {}
    for record in image.visible(None, None, None):
        if _under(record.key, left):
            left_live[record.key[len(left):]] = record
        elif _under(record.key, right):
            right_live[record.key[len(right):]] = record

    # The suffix universe is the union of both sides. Every suffix produces a
    # record under each prefix: the opposite side's value when it exists,
    # otherwise a tombstone at the origin of a one-sided key.
    suffixes = sorted(set(left_live) | set(right_live))
    records = {}

    def place(name, value):
        if name in records:
            raise RequestError("交换目标键冲突，卷未变化")
        records[name] = Record(name, sequence, value)

    for suffix in suffixes:
        source_left = left_live.get(suffix)
        source_right = right_live.get(suffix)
        # Under the right prefix goes the left-side value (or a tombstone).
        place(right + suffix,
              source_left.value if source_left is not None else None)
        # Under the left prefix goes the right-side value (or a tombstone).
        place(left + suffix,
              source_right.value if source_right is not None else None)

    if not records:
        raise RequestError("两个前缀下均无存活键，没有可交换的内容")
    # Substitution can lengthen a key past the 96-byte limit even when every
    # source key was legal. Validate before any durable work so an invalid
    # swap is rejected with the volume untouched.
    for name in records:
        key(name)
    return tuple(records[name] for name in sorted(records))
