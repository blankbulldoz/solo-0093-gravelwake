import logging
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import BoundedSemaphore, Thread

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
        self._shutting_down = False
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
        # A single ownership flag decides who releases the slot. The worker
        # flips it once its body actually runs; if a signal interrupts
        # Thread.start() before that, the worker never runs and this frame
        # releases the slot, so it is never returned twice.
        ownership = {"worker_started": False}

        def run():
            ownership["worker_started"] = True
            try:
                self.finish_request(request, address)
            except Exception:
                self.handle_error(request, address)
            finally:
                self.shutdown_request(request)
                self._release_slot()

        thread = Thread(target=run, name=f"gw-request-{address[1]}")
        thread.daemon = self.daemon_threads
        try:
            thread.start()
        except BaseException:
            if not ownership["worker_started"]:
                self._release_slot()
                self.shutdown_request(request)
            raise
        if not thread.daemon:
            self._threads.append(thread)

    def _release_slot(self):
        try:
            self._slots.release()
        except ValueError:
            # Shutdown may race the final ownership handoff; never let
            # bookkeeping noise mask the real shutdown path.
            if not self._shutting_down:
                raise

    def shutdown(self):
        self._shutting_down = True
        super().shutdown()
