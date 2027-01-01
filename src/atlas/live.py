"""Run one local collector and the read-only dispatch board. No external services."""

import argparse
import json
import threading
import time
from contextlib import closing
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from atlas.dispatch import ROOT, dashboard, import_editions, inbox, open_db, tick
from atlas.observations import capture


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/":
            payload = Path(__file__).with_name("dispatch.html").read_bytes()
            mime = "text/html"
        elif self.path == "/v1/dispatch":
            with closing(open_db(self.server.root)) as db:
                state = dashboard(db, self.server.source, time.time())
            payload = json.dumps(state, allow_nan=False).encode()
            mime = "application/json"
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", mime + "; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def work(root, source, once, offline, stop):
    poll = 0
    with closing(open_db(root)) as db:
        while not stop.is_set():
            if source == "bike" and time.monotonic() >= poll:
                delay = 60
                try:
                    if not offline:
                        delay = capture(root)
                    import_editions(db, root, offline=offline)
                except (
                    OSError,
                    HTTPException,
                    ValueError,
                    TypeError,
                    KeyError,
                    OverflowError,
                ) as exc:
                    print("Station update failed", exc, flush=True)
                poll = time.monotonic() + delay
            elif source == "taxi":
                inbox(db, root)
            tick(db, source, force=once)
            if once:
                print(json.dumps(dashboard(db, source, time.time())))
                return
            stop.wait(5)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=["taxi", "bike"], default="bike")
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--once", action="store_true")
    parser.add_argument(
        "--offline", action="store_true", help="Use already captured station reports"
    )
    args = parser.parse_args()
    stop = threading.Event()
    if args.once:
        work(args.root, args.source, True, args.offline, stop)
        return
    with ThreadingHTTPServer(("127.0.0.1", args.port), Handler) as server:
        server.source = args.source
        server.root = args.root
        print(
            f"Atlas dispatch board at http://127.0.0.1:{server.server_port}", flush=True
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            work(args.root, args.source, False, args.offline, stop)
        except KeyboardInterrupt:
            stop.set()
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    main()
