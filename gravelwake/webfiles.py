from pathlib import Path, PurePosixPath

from .errors import RequestError

WEB = Path(__file__).resolve().parent.parent / "web"
_TYPES = {".html": "text/html", ".css": "text/css", ".js": "text/javascript"}


def asset(path):
    if path == "/":
        return "text/html; charset=utf-8", (WEB / "index.html").read_bytes()
    candidate = PurePosixPath(path)
    if (len(candidate.parts) != 4 or candidate.parts[1:3] not in
            (("assets", "styles"), ("assets", "scripts")) or candidate.suffix not in _TYPES):
        raise RequestError("入口不存在", 404)
    target = WEB.joinpath(*candidate.parts[2:])
    if not target.is_file():
        raise RequestError("资源不存在", 404)
    return _TYPES[candidate.suffix] + "; charset=utf-8", target.read_bytes()
