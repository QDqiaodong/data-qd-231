"""Synthetic service and a deployment drain over real loopback HTTP."""
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from socketserver import ThreadingMixIn
from threading import Event, Thread
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server

from draining import Drain


class Server(ThreadingMixIn, WSGIServer):
    daemon_threads = True


class Quiet(WSGIRequestHandler):
    def log_message(self, *_):
        pass


def request(port, path):
    conn = HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        conn.request("GET", path)
        with conn.getresponse() as res:
            return res.status, res.read()
    finally:
        conn.close()


def run():
    started, release = Event(), Event()
    gate = Drain()

    def app(environ, start_response):
        start_response("200 OK", [("Content-Type", "text/plain"), ("Content-Length", "4")])
        started.set()
        if not release.wait(3):
            raise RuntimeError("demo did not release request")
        return [b"done"]

    with make_server("127.0.0.1", 0, gate.wrap(app), Server, Quiet) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": .02})
        thread.start()
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(request, server.server_port, "/first")
                try:
                    assert started.wait(2)
                    active = gate.begin()
                    rejected = request(server.server_port, "/new")
                    premature = gate.wait(0)
                finally:
                    release.set()
                completed = pending.result(timeout=4)
                drained = gate.wait(2)
        finally:
            server.shutdown()
            thread.join()
    return active, rejected, premature, completed, drained


if __name__ == "__main__":
    outcome = run()
    assert outcome == (1, (503, b"draining"), False, (200, b"done"), True)
    print("initially active=%d; new request=%d; existing response=%d; drained=%s" %
          (outcome[0], outcome[1][0], outcome[3][0], outcome[4]))
