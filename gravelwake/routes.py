from urllib.parse import urlsplit

from .errors import RequestError
from .fixtures import transect
from .http_input import body, scan_query
from .rehearsal import rehearse
from .webfiles import asset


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
        if path == "/api/maintenance":
            kind_payload = body(handler, ("kind",), optional=("limit", "runs"))
            kind = kind_payload["kind"]
            if kind in ("compact-start", "compact-step"):
                return volume.start(kind, kind_payload)
            return volume.start(kind)
        if path == "/api/rehearsal":
            return rehearse(body(handler, ("case",))["case"])
    prefix = "/api/views/"
    if method == "DELETE" and path.startswith(prefix) and len(path) == len(prefix) + 32:
        volume.release(path[len(prefix):])
        return {"released": True}
    raise RequestError("入口不存在", 404)
