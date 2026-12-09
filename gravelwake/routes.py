from urllib.parse import urlsplit

from .errors import RequestError
from .fixtures import transect
from .http_input import (body, diff_page_query, diff_query, json_object,
                         scan_query)
from .rehearsal import rehearse
from .webfiles import asset

VIEW_PREFIX = "/api/views/"
DIFF_PREFIX = "/api/diffs/"
TOKEN_LEN = 32


def _token_path(path, prefix):
    return (path.startswith(prefix) and len(path) == len(prefix) + TOKEN_LEN
            and path[len(prefix):].isalnum())


def handle_route(handler):
    request = urlsplit(handler.path)
    path = request.path
    method = handler.command
    volume = handler.server.volume
    if method == "GET":
        if path == "/api/volume":
            return volume.status()
        if path == "/api/scan":
            return volume.scan(**scan_query(request.query))
        if path in ("/api/diff", "/api/view-diff", "/api/views/diff"):
            return volume.diff(**diff_query(request.query))
        if _token_path(path, DIFF_PREFIX):
            return volume.diff_session_page(
                path[len(DIFF_PREFIX):], **diff_page_query(request.query))
        if path == "/api/sample":
            return transect()
        mime, data = asset(path)
        handler.send_data(200, mime, data)
        return None
    if method == "POST":
        if path == "/api/commit":
            return volume.commit(body(handler, ("changes",))["changes"])
        if path == "/api/views":
            body(handler, ())
            return volume.pin()
        if path in ("/api/diff", "/api/view-diff", "/api/views/diff"):
            return volume.diff_payload(json_object(handler))
        if path == "/api/diffs":
            payload = body(handler, ("left", "right"))
            return volume.diff_session_create(payload["left"], payload["right"])
        if path == "/api/maintenance":
            return volume.start(body(handler, ("kind",))["kind"])
        if path == "/api/rehearsal":
            return rehearse(body(handler, ("case",))["case"])
    if method == "DELETE":
        if _token_path(path, VIEW_PREFIX):
            volume.release(path[len(VIEW_PREFIX):])
            return {"released": True}
        if _token_path(path, DIFF_PREFIX):
            return volume.diff_session_delete(path[len(DIFF_PREFIX):])
    raise RequestError("入口不存在", 404)
