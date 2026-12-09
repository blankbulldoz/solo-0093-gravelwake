from urllib.parse import parse_qs

from .encoding import decode
from .errors import RequestError

MAX_BODY = 8 * 1024 * 1024


def body(handler, expected):
    data = json_object(handler)
    if not isinstance(data, dict) or set(data) != set(expected):
        raise RequestError("请求字段不完整或存在未知字段")
    return data


def json_object(handler):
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
    if not isinstance(result, dict):
        raise RequestError("请求体须为 JSON 对象")
    return result


def _query_params(query, allowed, max_fields):
    try:
        raw = parse_qs(query, keep_blank_values=True, strict_parsing=True,
                      max_num_fields=max_fields)
        if set(raw) - allowed or any(len(items) != 1 for items in raw.values()):
            raise ValueError("读取参数")
        params = {name: items[0] for name, items in raw.items()}
    except ValueError as exc:
        raise RequestError("读取参数无效") from exc
    for name in ("lower", "upper", "after"):
        if params.get(name) == "":
            params.pop(name, None)
    if "limit" in params:
        try:
            params["limit"] = int(params["limit"])
        except ValueError as exc:
            raise RequestError("读取参数无效") from exc
    return params


def scan_query(query):
    return _query_params(query, {"lower", "upper", "after", "limit", "view"}, 5)


def diff_query(query):
    params = _query_params(
        query,
        {"left", "right", "lower", "upper", "after", "limit",
         "a", "b", "l", "r", "view_left", "view_right", "left_view", "right_view"},
        12)
    # 兼容不同命名习惯：a/l/view_left 等都映射到 left，b/r/view_right 映射到 right。
    params.setdefault("left", params.pop("left", None) or
                       params.pop("a", None) or params.pop("l", None) or
                       params.pop("view_left", None) or params.pop("left_view", None))
    params.setdefault("right", params.pop("right", None) or
                      params.pop("b", None) or params.pop("r", None) or
                      params.pop("view_right", None) or params.pop("right_view", None))
    if params["left"] is None:
        params.pop("left", None)
    if params["right"] is None:
        params.pop("right", None)
    return params


def diff_page_query(query):
    return _query_params(query, {"lower", "upper", "after", "limit"}, 5)
