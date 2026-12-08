import argparse
import os
import signal
from pathlib import Path

from .engine import Volume
from .errors import VolumeError
from .http_server import WorkbenchServer


def main():
    parser = argparse.ArgumentParser(description="启动砾汛 HTTP 工作台")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8043)
    parser.add_argument("--data", type=Path, default=Path(os.environ.get("GRAVELWAKE_DATA", ".gravelwake")))
    args = parser.parse_args()

    def stop(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    try:
        with Volume(args.data) as volume, WorkbenchServer((args.host, args.port), volume) as http:
            address, port = http.server_address[:2]
            print(f"砾汛工作台 http://{address}:{port} · 提交 {volume.recovery['head']}", flush=True)
            try:
                http.serve_forever()
            except KeyboardInterrupt:
                pass
    except VolumeError as exc:
        parser.exit(2, f"打开失败 [{exc.code}] {exc}\n")


if __name__ == "__main__":
    main()
