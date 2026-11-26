from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from http.client import HTTPConnection
from threading import Barrier, Event, Thread
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server
from socketserver import ThreadingMixIn
import unittest

from demo import run
from draining import Drain, RollingDrain


class DrainTest(unittest.TestCase):
    def test_real_http_admission_and_finish(self):
        self.assertEqual(run(), (1, (503, b"draining"), False, (200, b"done"), True))

    def test_stream_holds_permit_through_last_chunk_and_closes_once(self):
        gate = Drain()
        closed = []

        def body():
            try:
                yield b"a"
                yield b"b"
            finally:
                closed.append(True)

        stream = gate.wrap(lambda *_: body())({}, None)
        self.assertEqual(next(stream), b"a")
        self.assertEqual(gate.begin(), 1)
        self.assertEqual(next(stream), b"b")
        self.assertFalse(gate.wait(0))
        self.assertEqual(list(stream), [])
        stream.close()
        self.assertEqual(closed, [True])
        self.assertTrue(gate.wait(0))

    def test_early_close_without_iteration(self):
        gate = Drain()
        closed = []

        class Body:
            def __iter__(self):
                raise AssertionError("must not start")

            def close(self):
                closed.append(True)

        stream = gate.wrap(lambda *_: Body())({}, None)
        self.assertEqual(gate.begin(), 1)
        stream.close()
        self.assertEqual(closed, [True])
        self.assertEqual(gate.begin(), 0)

    def test_app_and_generator_errors_release_permits(self):
        gate = Drain()

        def broken():
            raise ValueError("broken")
            yield

        def bad_app(*_):
            raise ValueError("bad app")

        with self.assertRaisesRegex(ValueError, "bad app"):
            gate.wrap(bad_app)({}, None)
        stream = gate.wrap(lambda *_: broken())({}, None)
        self.assertEqual(gate.begin(), 1)
        with self.assertRaisesRegex(ValueError, "broken"):
            next(stream)
        self.assertTrue(gate.wait(0))

    def test_waiter_is_notified_when_empty_worker_begins_drain(self):
        gate = Drain()
        entered = Event()

        def wait_before_begin():
            with gate._gate:
                entered.set()
                return gate.wait(3)

        with ThreadPoolExecutor(max_workers=1) as pool:
            waiter = pool.submit(wait_before_begin)
            self.assertTrue(entered.wait(1))
            self.assertEqual(gate.begin(), 0)
            self.assertTrue(waiter.result(1))


class SpyStartResponse:
    def __init__(self):
        self.status = None
        self.headers = None
        self.exc_info = None

    def __call__(self, status, headers, exc_info=None):
        self.status = status
        self.headers = headers
        self.exc_info = exc_info


def invoke_wsgi(app, lane, environ=None):
    env = {"drain.lane": lane}
    if environ:
        env.update(environ)
    start_response = SpyStartResponse()
    response = app(env, start_response)
    body = b"".join(response)
    close = getattr(response, "close", None)
    if close is not None:
        close()
    return start_response.status, body, start_response.headers


class CloseCountBody:
    def __init__(self, chunks=(b"chunk",)):
        self.chunks = list(chunks)
        self.closed = 0

    def __iter__(self):
        for chunk in self.chunks:
            yield chunk

    def close(self):
        self.closed += 1


class IterCreateErrorBody(CloseCountBody):
    def __iter__(self):
        raise ValueError("iterator creation failed")


class IterErrorBody(CloseCountBody):
    def __iter__(self):
        yield b"before-error"
        raise ValueError("iteration failed")


class RaisingCloseBody:
    def __init__(self):
        self.closed = 0

    def __iter__(self):
        yield b"close-error"

    def close(self):
        self.closed += 1
        raise RuntimeError("close failed")


class BlockingCloseBody:
    def __init__(self):
        self.entered = Event()
        self.release = Event()
        self.closed = 0

    def __iter__(self):
        yield b"slow-close"

    def close(self):
        self.closed += 1
        self.entered.set()
        if not self.release.wait(5):
            raise RuntimeError("test did not release blocking close")


class RollingDrainValidationTest(unittest.TestCase):
    @staticmethod
    def app(environ, start_response):
        start_response("200 OK", [])
        return [b"ok"]

    def test_valid_minimal_configuration(self):
        gate = RollingDrain({"lane": 0}, [("worker", 1, {"lane"}, self.app)])
        self.assertTrue(gate.begin("worker"))
        self.assertTrue(gate.wait("worker", 0))

    def test_invalid_configurations_raise_value_error(self):
        valid_workers = [("A", 1, {"a"}, self.app)]
        cases = [
            ({}, valid_workers),
            ({"": 1}, valid_workers),
            ({"a": -1}, valid_workers),
            ({"a": 65}, valid_workers),
            ({"a": True}, valid_workers),
            ({"a": "1"}, valid_workers),
            ({"a": 1}, []),
            ({"a": 1}, [("A", 0, {"a"}, self.app)]),
            ({"a": 1}, [("A", 9, {"a"}, self.app)]),
            ({"a": 1}, [("A", 1, set(), self.app)]),
            ({"a": 1}, [("A", 1, {"unknown"}, self.app)]),
            ({"a": 1}, [("A", 1, {"a"}, None)]),
            ({"a": 1}, [("A", 1, {"a"}, self.app),
                        ("A", 1, {"a"}, self.app)]),
            ({"a": 1}, [("A", 8, {"a"}, self.app)] * 9),
            ({"a": 1}, [(1, 1, {"a"}, self.app)]),
            ({"a": 1}, [("A", 1, "a", self.app)]),
        ]
        for floors, workers in cases:
            with self.subTest(floors=floors, workers=workers):
                with self.assertRaises(ValueError):
                    RollingDrain(floors, workers)

    def test_worker_and_lane_count_limits(self):
        app = self.app
        with self.assertRaises(ValueError):
            RollingDrain({str(i): 0 for i in range(9)},
                        [("A", 1, {"0"}, app)])
        with self.assertRaises(ValueError):
            RollingDrain(
                {"a": 0},
                [("w%d" % i, 1, {"a"}, app) for i in range(17)],
            )

    def test_initial_capability_must_cover_all_floors_simultaneously(self):
        app = self.app
        with self.assertRaises(ValueError):
            RollingDrain(
                {"a": 1, "b": 1},
                [("A", 1, {"a", "b"}, app)],
            )
        gate = RollingDrain(
            {"a": 1, "b": 1},
            [("A", 1, {"a", "b"}, app), ("B", 1, {"a"}, app)],
        )
        self.assertIsNotNone(gate)


class RollingDrainRoutingScenarioTest(unittest.TestCase):
    def test_lane_rerouting_and_failed_drain_keep_guarantees(self):
        calls = {"A": 0, "B": 0, "C": 0}
        c_body = CloseCountBody([b"c1", b"c2"])

        def app_for(name):
            def app(environ, start_response):
                calls[name] += 1
                start_response("200 OK", [("Content-Type", "text/plain")])
                if name == "C":
                    return c_body
                return [name.encode()]
            return app

        gate = RollingDrain(
            {"a": 1, "b": 1},
            [
                ("A", 1, {"a", "b"}, app_for("A")),
                ("B", 1, {"a"}, app_for("B")),
                ("C", 1, {"b"}, app_for("C")),
            ],
        )

        a_response = gate({"drain.lane": "a"}, SpyStartResponse())
        self.assertEqual(next(a_response), b"A")

        c_response = gate({"drain.lane": "b"}, SpyStartResponse())
        self.assertEqual(next(c_response), b"c1")
        self.assertEqual(calls, {"A": 1, "B": 0, "C": 1})

        self.assertFalse(gate.begin("C"))

        a_response.close()
        self.assertTrue(gate.begin("C"))
        self.assertTrue(gate.begin("C"))  # Idempotent.
        self.assertFalse(gate.wait("C", 0))

        self.assertEqual(invoke_wsgi(gate, "a")[:2], ("200 OK", b"B"))
        self.assertEqual(invoke_wsgi(gate, "b")[:2], ("200 OK", b"A"))

        self.assertEqual(next(c_response), b"c2")
        self.assertFalse(gate.wait("C", 0))  # Last byte is not exhaustion.
        c_response.close()
        self.assertEqual(c_body.closed, 1)
        self.assertTrue(gate.wait("C", 2))

        self.assertFalse(gate.begin("B"))
        self.assertFalse(gate.wait("B", 0))  # Failed begin is not a drain.
        self.assertEqual(invoke_wsgi(gate, "a")[:2], ("200 OK", b"B"))

        with self.assertRaises(KeyError):
            gate.begin("missing")
        with self.assertRaises(KeyError):
            gate.wait("missing", 0)

    def test_unknown_and_unsafe_requests_do_not_call_apps(self):
        calls = []

        def app(environ, start_response):
            calls.append(environ["drain.lane"])
            start_response("200 OK", [])
            return [b"ok"]

        gate = RollingDrain(
            {"a": 1, "b": 1},
            [("A", 1, {"a", "b"}, app), ("B", 1, {"a"}, app)],
        )

        status, body, headers = invoke_wsgi(gate, "missing")
        self.assertEqual(status, "400 Bad Request")
        self.assertEqual(body, b"unknown lane")
        self.assertEqual(dict(headers)["Content-Length"], str(len(body)))

        start_response = SpyStartResponse()
        missing_response = gate({}, start_response)
        self.assertEqual(start_response.status, "400 Bad Request")
        self.assertEqual(b"".join(missing_response), b"unknown lane")

        busy_gate = RollingDrain(
            {"x": 0}, [("A", 1, {"x"}, app)]
        )
        occupied = busy_gate({"drain.lane": "x"}, SpyStartResponse())
        self.assertEqual(next(occupied), b"ok")
        status, body, headers = invoke_wsgi(busy_gate, "x")
        self.assertEqual(status, "503 Service Unavailable")
        self.assertEqual(body, b"no safe slot")
        self.assertEqual(dict(headers)["Content-Length"], str(len(body)))
        self.assertEqual(calls, ["x"])
        occupied.close()


class RollingDrainBoundaryAndConcurrencyTest(unittest.TestCase):
    def test_object_before_first_byte_is_consistently_owned_by_worker(self):
        calls = []

        def app_a(environ, start_response):
            calls.append("A")
            start_response("200 OK", [])
            return [b"A-body"]

        def app_b(environ, start_response):
            calls.append("B")
            start_response("200 OK", [])
            return [b"B-body"]

        gate = RollingDrain(
            {"x": 0},
            [("A", 1, {"x"}, app_a), ("B", 1, {"x"}, app_b)],
        )
        response = gate({"drain.lane": "x"}, SpyStartResponse())

        # This implementation admits and calls the selected WSGI app eagerly.
        self.assertEqual(calls, ["A"])
        self.assertTrue(gate.begin("A"))
        self.assertFalse(gate.wait("A", 0))

        self.assertEqual(b"".join(response), b"A-body")
        self.assertTrue(gate.wait("A", 2))
        self.assertEqual(calls, ["A"])

        self.assertEqual(invoke_wsgi(gate, "x")[:2],
                         ("200 OK", b"B-body"))

    def test_blocking_cleanup_keeps_worker_undrained_but_not_others(self):
        body = BlockingCloseBody()

        def app_a(environ, start_response):
            start_response("200 OK", [])
            return body

        def app_b(environ, start_response):
            start_response("200 OK", [])
            return [b"B"]

        gate = RollingDrain(
            {"x": 0},
            [("A", 1, {"x"}, app_a), ("B", 1, {"x"}, app_b)],
        )
        response = gate({"drain.lane": "x"}, SpyStartResponse())
        self.assertEqual(next(response), b"slow-close")
        self.assertTrue(gate.begin("A"))

        closer = Thread(target=response.close)
        closer.start()
        self.assertTrue(body.entered.wait(2))
        self.assertFalse(gate.wait("A", 0))

        self.assertEqual(invoke_wsgi(gate, "x")[:2], ("200 OK", b"B"))

        body.release.set()
        closer.join(5)
        self.assertFalse(closer.is_alive())
        self.assertEqual(body.closed, 1)
        response.close()
        self.assertEqual(body.closed, 1)
        self.assertTrue(gate.wait("A", 2))

    def test_concurrent_begins_allow_only_jointly_safe_removal(self):
        def app(environ, start_response):
            start_response("200 OK", [])
            return [b"ok"]

        gate = RollingDrain(
            {"x": 1},
            [("A", 1, {"x"}, app), ("B", 1, {"x"}, app)],
        )
        barrier = Barrier(2)

        def begin(worker_id):
            barrier.wait(5)
            return gate.begin(worker_id)

        with ThreadPoolExecutor(max_workers=2) as pool:
            future_a = pool.submit(begin, "A")
            future_b = pool.submit(begin, "B")
            removed_a = future_a.result(5)
            removed_b = future_b.result(5)

        self.assertEqual(sorted((removed_a, removed_b)), [False, True])
        if removed_a:
            self.assertTrue(gate.wait("A", 0))
            self.assertFalse(gate.begin("B"))
        else:
            self.assertTrue(gate.wait("B", 0))
            self.assertFalse(gate.begin("A"))

    def test_two_requests_cannot_share_one_slot(self):
        entered = Event()
        release = Event()
        calls = []
        barrier = Barrier(2)

        def app(environ, start_response):
            calls.append(environ["drain.lane"])
            entered.set()
            if not release.wait(5):
                raise RuntimeError("test did not release app")
            start_response("200 OK", [])
            return [b"winner"]

        gate = RollingDrain({"x": 0}, [("A", 1, {"x"}, app)])

        def request():
            barrier.wait(5)
            start_response = SpyStartResponse()
            response = gate({"drain.lane": "x"}, start_response)
            return start_response.status, response

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(request)
            second = pool.submit(request)
            try:
                self.assertTrue(entered.wait(2))
                self.assertEqual(len(calls), 1)

                done, _ = wait((first, second), timeout=2,
                               return_when=FIRST_COMPLETED)
                self.assertEqual(len(done), 1)
                status, response = done.pop().result(5)
                self.assertEqual(status, "503 Service Unavailable")
                self.assertEqual(b"".join(response), b"no safe slot")
            finally:
                release.set()

            results = [first.result(5), second.result(5)]

        successes = []
        for status, response in results:
            if status.startswith("200"):
                successes.append(b"".join(response))
                response.close()
        self.assertEqual(successes, [b"winner"])
        self.assertEqual(len(calls), 1)


class RollingDrainResponseLifecycleTest(unittest.TestCase):
    def test_early_close_releases_slot_without_another_app_call(self):
        calls = []
        body = CloseCountBody([b"never-read"])

        def app(environ, start_response):
            calls.append(1)
            start_response("200 OK", [])
            return body

        gate = RollingDrain({"x": 0}, [("A", 1, {"x"}, app)])
        response = gate({"drain.lane": "x"}, SpyStartResponse())
        self.assertEqual(calls, [1])
        response.close()
        response.close()
        self.assertEqual(calls, [1])
        self.assertEqual(body.closed, 1)
        self.assertTrue(gate.begin("A"))
        self.assertTrue(gate.wait("A", 0))

    def test_last_chunk_keeps_slot_until_exhaustion(self):
        body = CloseCountBody([b"one", b"two"])

        def app(environ, start_response):
            start_response("200 OK", [])
            return body

        gate = RollingDrain({"x": 0}, [("A", 1, {"x"}, app)])
        response = gate({"drain.lane": "x"}, SpyStartResponse())
        self.assertEqual(next(response), b"one")
        self.assertTrue(gate.begin("A"))
        self.assertFalse(gate.wait("A", 0))
        self.assertEqual(next(response), b"two")
        self.assertFalse(gate.wait("A", 0))
        with self.assertRaises(StopIteration):
            next(response)
        self.assertEqual(body.closed, 1)
        self.assertTrue(gate.wait("A", 2))

    def test_app_error_releases_slot_and_worker_can_serve_again(self):
        state = {"fail": True, "calls": 0}

        def app(environ, start_response):
            state["calls"] += 1
            if state["fail"]:
                raise ValueError("bad app")
            start_response("200 OK", [])
            return [b"healthy"]

        gate = RollingDrain({"x": 0}, [("A", 1, {"x"}, app)])
        with self.assertRaisesRegex(ValueError, "bad app"):
            gate({"drain.lane": "x"}, SpyStartResponse())

        state["fail"] = False
        self.assertEqual(invoke_wsgi(gate, "x")[:2],
                         ("200 OK", b"healthy"))
        self.assertTrue(gate.begin("A"))
        self.assertTrue(gate.wait("A", 0))

    def test_iterator_creation_and_iteration_errors_close_once_and_release(self):
        for body in (IterCreateErrorBody(), IterErrorBody()):
            with self.subTest(body=type(body).__name__):
                def app(environ, start_response, body=body):
                    start_response("200 OK", [])
                    return body

                gate = RollingDrain({"x": 0}, [("A", 1, {"x"}, app)])
                response = gate({"drain.lane": "x"}, SpyStartResponse())
                with self.assertRaises(ValueError):
                    while True:
                        next(response)
                response.close()
                self.assertEqual(body.closed, 1)
                self.assertTrue(gate.begin("A"))
                self.assertTrue(gate.wait("A", 0))

    def test_iterator_creation_error_from_iter_call_releases(self):
        body = IterCreateErrorBody()

        def app(environ, start_response):
            start_response("200 OK", [])
            return body

        gate = RollingDrain({"x": 0}, [("A", 1, {"x"}, app)])
        response = gate({"drain.lane": "x"}, SpyStartResponse())
        with self.assertRaisesRegex(ValueError, "iterator creation failed"):
            iter(response)
        self.assertEqual(body.closed, 1)
        self.assertTrue(gate.begin("A"))
        self.assertTrue(gate.wait("A", 0))

    def test_cleanup_error_releases_slot_and_worker_can_serve_again(self):
        failing_body = RaisingCloseBody()
        bodies = [failing_body]

        def app(environ, start_response):
            start_response("200 OK", [])
            if bodies:
                return bodies.pop(0)
            return [b"healthy"]

        gate = RollingDrain({"x": 0}, [("A", 1, {"x"}, app)])
        response = gate({"drain.lane": "x"}, SpyStartResponse())
        with self.assertRaisesRegex(RuntimeError, "close failed"):
            response.close()
        response.close()
        self.assertEqual(failing_body.closed, 1)

        self.assertEqual(invoke_wsgi(gate, "x")[:2],
                         ("200 OK", b"healthy"))
        self.assertTrue(gate.begin("A"))
        self.assertTrue(gate.wait("A", 0))

    def test_cleanup_error_while_draining_still_reports_drained(self):
        body = RaisingCloseBody()

        def app(environ, start_response):
            start_response("200 OK", [])
            return body

        gate = RollingDrain({"x": 0}, [("A", 1, {"x"}, app)])
        response = gate({"drain.lane": "x"}, SpyStartResponse())
        self.assertTrue(gate.begin("A"))
        self.assertFalse(gate.wait("A", 0))
        with self.assertRaises(RuntimeError):
            response.close()
        self.assertTrue(gate.wait("A", 2))


class RollingDrainHttpTest(unittest.TestCase):
    def test_real_loopback_routing_unknown_lane_and_503(self):
        slow_armed = Event()
        slow_entered = Event()
        release_slow = Event()

        def app_a(environ, start_response):
            start_response("200 OK", [("Content-Length", "1")])
            return [b"A"]

        def app_b(environ, start_response):
            if slow_armed.is_set():
                slow_entered.set()
                if not release_slow.wait(5):
                    raise RuntimeError("test did not release slow B")
            start_response("200 OK", [("Content-Length", "1")])
            return [b"B"]

        gate = RollingDrain(
            {"x": 0},
            [("A", 1, {"x"}, app_a), ("B", 1, {"x"}, app_b)],
        )

        def labeling_app(environ, start_response):
            environ["drain.lane"] = environ.get("PATH_INFO", "/").strip("/")
            return gate(environ, start_response)

        class ThreadingServer(ThreadingMixIn, WSGIServer):
            daemon_threads = True

        class QuietHandler(WSGIRequestHandler):
            def log_message(self, *args):
                pass

        def get(port, path):
            connection = HTTPConnection("127.0.0.1", port, timeout=5)
            try:
                connection.request("GET", path)
                response = connection.getresponse()
                return response.status, response.read()
            finally:
                connection.close()

        with make_server("127.0.0.1", 0, labeling_app,
                         ThreadingServer, QuietHandler) as httpd:
            port = httpd.server_port
            server_thread = Thread(
                target=httpd.serve_forever, kwargs={"poll_interval": 0.02}
            )
            server_thread.start()
            try:
                self.assertEqual(get(port, "/x"), (200, b"A"))
                self.assertTrue(gate.begin("A"))
                self.assertTrue(gate.wait("A", 2))
                self.assertEqual(get(port, "/x"), (200, b"B"))
                self.assertEqual(get(port, "/missing"),
                                 (400, b"unknown lane"))

                slow_armed.set()
                with ThreadPoolExecutor(max_workers=1) as pool:
                    try:
                        slow_future = pool.submit(get, port, "/x")
                        self.assertTrue(slow_entered.wait(2))
                        self.assertEqual(get(port, "/x"),
                                         (503, b"no safe slot"))
                        release_slow.set()
                        self.assertEqual(slow_future.result(5), (200, b"B"))
                    finally:
                        release_slow.set()
            finally:
                httpd.shutdown()
                server_thread.join(5)
                release_slow.set()


if __name__ == "__main__":
    unittest.main()
