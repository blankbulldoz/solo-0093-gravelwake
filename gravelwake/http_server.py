import logging
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import BoundedSemaphore

from .encoding import encode
from .errors import RequestError, VolumeError
from .routes import handle_route


class Handler(BaseHTTPRequestHandler):
    def send_data(self, status, mime, data):
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(data)

    def _json(self, status, result):
        self.send_data(status, "application/json; charset=utf-8", encode(result))

    def _handle_route(self):
        try:
            try:
                result = handle_route(self)
            except RequestError as exc:
                self._json(exc.status, {"message": str(exc), **exc.details})
            except VolumeError as exc:
                self._json(503, {"message": str(exc), "code": exc.code})
            except (BrokenPipeError, ConnectionResetError, socket.timeout):
                return
            except OSError:
                logging.exception("卷或演练 I/O 失败")
                self._json(503, {"message": "I/O 失败，提交结果可能待确认"})
            except Exception:
                logging.exception("请求未完成")
                self._json(500, {"message": "请求未完成"})
            else:
                if result is not None:
                    self._json(200, result)
        except (BrokenPipeError, ConnectionResetError, socket.timeout):
            return

    do_GET = _handle_route
    do_POST = _handle_route
    do_DELETE = _handle_route


class WorkbenchServer(ThreadingHTTPServer):
    daemon_threads = False

    def __init__(self, address, volume):
        self.volume = volume
        self._slots = BoundedSemaphore(24)
        super().__init__(address, Handler)

    def get_request(self):
        connection, address = super().get_request()
        connection.settimeout(20)
        return connection, address

    def process_request(self, request, address):
        if not self._slots.acquire(blocking=False):
            data = encode({"message": "并发请求已满"})
            try:
                request.settimeout(0.1)
                headers = ("HTTP/1.0 503 Service Unavailable\r\n"
                           "Content-Type: application/json; charset=utf-8\r\n"
                           f"Content-Length: {len(data)}\r\n\r\n").encode("ascii")
                request.sendall(headers + data)
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self._slots.release()
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self._slots.release()
