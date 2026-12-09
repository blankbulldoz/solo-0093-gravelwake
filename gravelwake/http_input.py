from urllib.parse import parse_qs

from .encoding import decode
from .errors import RequestError

MAX_BODY = 8 * 1024 * 1024


def body(handler, expected):
    if handler.headers.get_content_type() != "application/json":
        raise RequestError("请求须使用 JSON", 415)
    try:
        size = int(handler.headers.get("Content-Length", "0"))
    except ValueError as exc:
        raise RequestError("请求长度无效") from exc
    if not 1 <= size <= MAX_BODY:
        raise RequestError("请求长度超出范围", 413)
    data = handler.rfile.read(size)
    if len(data) != size:
        raise RequestError("请求体未完整送达")
    try:
        result = decode(data)
    except (ValueError, RecursionError) as exc:
        raise RequestError("JSON 格式无效") from exc
    if not isinstance(result, dict) or set(result) != set(expected):
        raise RequestError("请求字段不完整或存在未知字段")
    return result


def scan_query(query):
    try:
        raw = parse_qs(query, keep_blank_values=True, strict_parsing=True, max_num_fields=6)
        allowed = {"lower", "upper", "after", "limit", "view", "budget"}
        if set(raw) - allowed or any(len(items) != 1 for items in raw.values()):
            raise ValueError("读取参数")
        params = {name: items[0] for name, items in raw.items()}
        for name in ("limit", "budget"):
            if name in params:
                params[name] = int(params[name])
        return params
    except ValueError as exc:
        raise RequestError("读取参数无效") from exc
