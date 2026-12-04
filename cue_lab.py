import argparse
import http.client
import signal
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Lock
from urllib.parse import urlsplit

from archive.api import serve_archive
from monitor.api import serve_monitor
from service_support import LocalServer, SEATS, encode, request_json, running_server
from show.live_api import serve_live
from show.seed import seed_demo


class ReplyGate:
    def __init__(self, method, path, *, drop=False):
        self.method = method
        self.path = path
        self.drop = drop
        self.arrived = Event()
        self.release = Event()
        self._lock = Lock()
        self._used = False

    def take(self, method, path):
        with self._lock:
            if self._used or (method, urlsplit(path).path) != (self.method, self.path):
                return False
            self._used = True
            return True


class RelayHandler(BaseHTTPRequestHandler):
    def log_request(self, code="-", size="-"):
        pass

    def forward(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length else None
        headers = {}
        if self.headers.get("Content-Type"):
            headers["Content-Type"] = self.headers["Content-Type"]
        peer = http.client.HTTPConnection("127.0.0.1", self.server.upstream, timeout=5)
        try:
            peer.request(self.command, self.path, body, headers)
            reply = peer.getresponse()
            status = reply.status
            content_type = reply.getheader("Content-Type", "application/json")
            response_body = reply.read()
        except (OSError, http.client.HTTPException):
            self.send_error(502)
            return
        finally:
            peer.close()
        gate = self.server.gate
        if gate.take(self.command, self.path):
            gate.arrived.set()
            if not gate.release.wait(timeout=5):
                self.send_error(504)
                return
            if gate.drop:
                self.close_connection = True
                return
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(response_body)))
        self.end_headers()
        self.wfile.write(response_body)

    do_GET = forward
    do_POST = forward


def relay(upstream, gate, port=0):
    server = LocalServer(RelayHandler, port)
    server.upstream = upstream
    server.gate = gate
    return server


def expect(port, method, route, status=200, **params):
    code, body = request_json(port, method, route, params)
    if code != status:
        raise RuntimeError(f"{method} {route}: expected {status}, got {code} {body}")
    return body


@contextmanager
def lecture(root, port=0):
    live_db = root / "room.sqlite3"
    monitor_db = root / "monitor.sqlite3"
    room = seed_demo(live_db)["room"]
    with ExitStack() as stack:
        live_server = stack.enter_context(serve_live(live_db, port))
        monitor_server = stack.enter_context(serve_monitor(monitor_db, live_port=live_server.server_port))
        live_server.paths["monitor_port"] = monitor_server.server_port
        live = stack.enter_context(running_server(live_server))
        monitor = stack.enter_context(running_server(monitor_server))
        archive = stack.enter_context(running_server(serve_archive(root / "archive.sqlite3", live_db, monitor_db)))
        opened = expect(live, "POST", "/open", room=room, opening_id="cue-lab-open")
        for beat in (1, 2, 3):
            for source, value in (("background", 100), (opened["bindings"]["A"], 0), (opened["bindings"]["B"], 0)):
                expect(live, "POST", "/submit", room=room, beat=beat, source=source, value=value)
        yield room, live, monitor, archive


def dispatch(live, monitor, room, beat):
    result = expect(live, "POST", "/dispatch", room=room, beat=beat)
    expect(monitor, "POST", "/receive", room=room, beat=beat, frame=result["frame"])
    return result


def baseline(root):
    with lecture(root) as (room, live, monitor, archive):
        dispatch(live, monitor, room, 1)
        receipt_key = {"room": room, "seat": "A", "request_id": "listen"}
        play = {**receipt_key, "beat": 1, "action": "play"}
        expect(monitor, "GET", "/receipt", 404, **receipt_key)
        gate = ReplyGate("POST", "/play", drop=True)
        with running_server(relay(monitor, gate)) as relayed, ThreadPoolExecutor(max_workers=1) as calls:
            waiting = calls.submit(request_json, relayed, "POST", "/play", play)
            try:
                if not gate.arrived.wait(timeout=4):
                    raise RuntimeError("play did not reach the reply gate")
                receipt = expect(monitor, "GET", "/receipt", **receipt_key)
            finally:
                gate.release.set()
            try:
                waiting.result(timeout=5)
            except http.client.RemoteDisconnected:
                pass
            else:
                raise RuntimeError("play response was not dropped")
        if receipt["status"] != "played" or receipt["sound"] != 100:
            raise RuntimeError(f"unexpected seat receipt: {receipt}")
        if expect(monitor, "POST", "/play", **play) != receipt:
            raise RuntimeError("play replay changed its receipt")
        first = [dispatch(live, monitor, room, beat) for beat in (3, 2)]
        for sent in first:
            beat = sent["beat"]
            if expect(live, "POST", "/dispatch", room=room, beat=beat) != sent:
                raise RuntimeError(f"dispatch replay changed beat {beat}")
        for beat in (1, 2, 3):
            for seat in SEATS:
                if (seat, beat) != ("A", 1):
                    expect(monitor, "POST", "/play", room=room, seat=seat, beat=beat,
                           request_id=f"skip-{seat}-{beat}", action="skip")
        expect(archive, "POST", "/seal", room=room, seal_id="cue-lab-close")
        review = expect(archive, "GET", "/review", seal_id="cue-lab-close", track="public")
        sounds = [sent["public"]["sound"] for sent in first]
        archived = [(item["beat"], item["sound"]) for item in review["items"]]
        if sounds != [100, 100] or archived != [(1, 100), (2, 100), (3, 100)]:
            raise RuntimeError(f"unexpected V1 public results: {sounds}, {archived}")
        print(encode({"scenario": "v1-listen-reply-dropped", "receipt": receipt,
                      "dispatch_order": [3, 2], "public_sounds": sounds, "archive": archived}))


def main():
    parser = argparse.ArgumentParser(description="Run the lecture HTTP lab")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("baseline")
    serve = commands.add_parser("serve")
    serve.add_argument("--host", default="127.0.0.1", choices=["127.0.0.1"])
    serve.add_argument("--port", type=int, default=0)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="lecture-cue-lab-") as directory:
        root = Path(directory)
        if args.command == "baseline":
            baseline(root)
        else:
            stopped = Event()
            signal.signal(signal.SIGTERM, lambda *_: stopped.set())
            try:
                with lecture(root, args.port) as (room, live, monitor, archive):
                    print(encode({"room": room, "live": live, "monitor": monitor, "archive": archive}), flush=True)
                    stopped.wait()
            except KeyboardInterrupt:
                pass


if __name__ == "__main__":
    main()
