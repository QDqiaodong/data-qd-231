"""Tests for budget-bounded WSGI export spooling."""

import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from socketserver import ThreadingMixIn
from threading import Event, Thread
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server

from draining import RollingDrain
from export_spool import ExportSpool, _SpooledResponse


MIB = 1024 * 1024
CHUNK = 64 * 1024


class SpyStartResponse:
    def __init__(self):
        self.status = None
        self.headers = None
        self.exc_info = None

    def __call__(self, status, headers, exc_info=None):
        self.status = status
        self.headers = headers
        self.exc_info = exc_info
        return None


def invoke_wsgi(app, environ=None):
    env = dict(environ or {})
    start_response = SpyStartResponse()
    response = app(env, start_response)
    try:
        body = b"".join(response)
    finally:
        close = getattr(response, "close", None)
        if close is not None:
            close()
    return start_response.status, body, start_response.headers


def chunks(data, size=CHUNK):
    return [data[i:i + size] for i in range(0, len(data), size)]


def close_response(response):
    close = getattr(response, "close", None)
    if close is not None:
        close()


class CountedBody:
    def __init__(self, chunks=(), error=None, close_error=None):
        self._chunks = list(chunks)
        self._error = error
        self._close_error = close_error
        self.closed = 0

    def __iter__(self):
        for chunk in self._chunks:
            yield chunk
        if self._error is not None:
            raise self._error

    def close(self):
        self.closed += 1
        if self._close_error is not None:
            raise self._close_error


class ValidationAndPassthroughTest(unittest.TestCase):
    def test_budget_must_be_an_integer_in_range(self):
        def app(environ, start_response):
            raise AssertionError("app should not be called")

        with tempfile.TemporaryDirectory() as directory:
            for budget in (-1, 256 * MIB + 1, "10", 1.5, None, True, False):
                with self.subTest(budget=budget):
                    with self.assertRaises(ValueError):
                        ExportSpool(app, directory, budget)

    def test_invalid_marker_raises_before_app(self):
        calls = []

        def app(environ, start_response):
            calls.append(1)
            raise AssertionError("app should not be called")

        with tempfile.TemporaryDirectory() as directory:
            middleware = ExportSpool(app, directory, 8)
            invalid = (0, -1, 64 * MIB + 1, True, False, "4", 4.0, None)
            for value in invalid:
                with self.subTest(value=value):
                    environ = {} if value is None else {"export.length": value}
                    # None in this table means a present None marker.
                    if value is None:
                        environ = {"export.length": None}
                    with self.assertRaises(ValueError):
                        middleware(environ, SpyStartResponse())
            self.assertEqual(calls, [])

    def test_unmarked_request_is_exact_passthrough(self):
        sentinel = object()
        seen = {}

        def app(environ, start_response):
            seen["start_response"] = start_response
            return sentinel

        with tempfile.TemporaryDirectory() as directory:
            middleware = ExportSpool(app, directory, 0)
            outer = SpyStartResponse()
            result = middleware({}, outer)
            self.assertIs(result, sentinel)
            self.assertIs(seen["start_response"], outer)

    def test_direct_response_closes_source_once_on_terminal_paths(self):
        for mode in ("early", "exhaust", "iteration-error"):
            with self.subTest(mode=mode):
                error = RuntimeError("direct source failed") \
                    if mode == "iteration-error" else None
                body = CountedBody([b"ab", b"cd"], error=error)

                def app(environ, start_response, body=body):
                    start_response("200 OK", [("Content-Length", "4")])
                    return body

                with tempfile.TemporaryDirectory() as directory:
                    middleware = ExportSpool(app, directory, 0)
                    response = middleware(
                        {"export.length": 4}, SpyStartResponse()
                    )

                    if mode == "early":
                        response.close()
                        response.close()
                    elif mode == "exhaust":
                        self.assertEqual(b"".join(response), b"abcd")
                        self.assertEqual(body.closed, 1)
                        response.close()
                    else:
                        with self.assertRaisesRegex(
                            RuntimeError, "direct source failed"
                        ):
                            b"".join(response)
                        self.assertEqual(body.closed, 1)
                        response.close()

                    self.assertEqual(body.closed, 1)
                    self.assertEqual(middleware._budget.used, 0)

    def test_non_200_router_response_leaves_no_budget_or_file(self):
        def app(environ, start_response):
            start_response("400 Bad Request", [("Content-Length", "12")])
            return [b"unknown lane"]

        with tempfile.TemporaryDirectory() as directory:
            middleware = ExportSpool(app, directory, 64 * MIB)
            start_response = SpyStartResponse()
            response = middleware({"export.length": 12}, start_response)
            self.assertEqual(start_response.status, "400 Bad Request")
            self.assertEqual(b"".join(response), b"unknown lane")
            close_response(response)
            self.assertEqual(middleware._budget.used, 0)
            self.assertEqual(os.listdir(directory), [])


class DrainAndReadmissionScenarioTest(unittest.TestCase):
    def test_drained_preferred_worker_and_direct_remaining_slot(self):
        length = CHUNK + 713
        expected = (b"export-spool-body-" * ((length // 18) + 1))[:length]
        calls = {"A": 0, "B": 0}

        def make_app(worker):
            def app(environ, start_response):
                calls[worker] += 1
                start_response("200 OK", [
                    ("Content-Length", str(length)),
                    ("Content-Type", "application/octet-stream"),
                ])
                return chunks(expected, 32 * 1024)
            return app

        gate = RollingDrain(
            {"export": 0},
            [
                ("A", 1, {"export"}, make_app("A")),
                ("B", 1, {"export"}, make_app("B")),
            ],
        )

        with tempfile.TemporaryDirectory() as directory:
            spool = ExportSpool(gate, directory, length)
            environ = {"drain.lane": "export", "export.length": length}

            first_start = SpyStartResponse()
            first = spool(dict(environ), first_start)
            self.assertIsInstance(first, _SpooledResponse)
            self.assertEqual(first_start.status, "200 OK")
            self.assertEqual(calls, {"A": 1, "B": 0})
            self.assertTrue(gate.begin("A"))
            self.assertTrue(gate.wait("A", 0))

            first_chunk = next(first)
            self.assertEqual(len(first_chunk), CHUNK)
            self.assertEqual(spool._budget.used, length)
            self.assertEqual(len(os.listdir(directory)), 1)

            # Budget is exactly occupied by the paused spool download, so the
            # next same-size export is direct rather than spooled.
            direct_start = SpyStartResponse()
            direct = spool(dict(environ), direct_start)
            self.assertNotIsInstance(direct, _SpooledResponse)
            self.assertEqual(direct_start.status, "200 OK")
            direct_chunk = next(direct)
            self.assertTrue(direct_chunk)
            self.assertEqual(calls, {"A": 1, "B": 1})

            # B's only slot is still occupied by the paused direct response.
            third_status, third_body, _ = invoke_wsgi(
                spool, {"drain.lane": "export", "export.length": length}
            )
            self.assertEqual(third_status, "503 Service Unavailable")
            self.assertEqual(third_body, b"no safe slot")
            self.assertEqual(calls, {"A": 1, "B": 1})

            direct_body = direct_chunk + b"".join(direct)
            close_response(direct)
            self.assertEqual(direct_body, expected)

            # The remaining worker can serve an ordinary request after direct
            # exhaustion/cleanup.
            ordinary_status, ordinary_body, _ = invoke_wsgi(
                spool, {"drain.lane": "export"}
            )
            self.assertEqual(ordinary_status, "200 OK")
            self.assertEqual(ordinary_body, expected)
            self.assertEqual(calls, {"A": 1, "B": 2})

            # The old paused spool download can still finish and then returns
            # its budget.  The extra join after the already-read first chunk
            # supplies all remaining bytes.
            old_body = first_chunk + b"".join(first)
            close_response(first)
            self.assertEqual(old_body, expected)
            self.assertEqual(spool._budget.used, 0)
            self.assertEqual(os.listdir(directory), [])

            # Budget is free, so the same-size export can spool again.
            again_start = SpyStartResponse()
            again = spool(dict(environ), again_start)
            self.assertIsInstance(again, _SpooledResponse)
            again_body = b"".join(again)
            close_response(again)
            self.assertEqual(again_body, expected)
            self.assertEqual(calls, {"A": 1, "B": 3})
            self.assertEqual(os.listdir(directory), [])

    def test_early_close_of_spooled_object_returns_budget_and_file(self):
        length = 12
        expected = b"twelve-bytes"
        body = CountedBody([expected])

        def app(environ, start_response):
            start_response("200 OK", [("Content-Length", str(length))])
            return body

        with tempfile.TemporaryDirectory() as directory:
            spool = ExportSpool(app, directory, length)
            response = spool(
                {"export.length": length}, SpyStartResponse()
            )
            self.assertIsInstance(response, _SpooledResponse)
            self.assertEqual(next(response), expected)
            self.assertEqual(spool._budget.used, length)
            response.close()
            response.close()
            self.assertEqual(spool._budget.used, 0)
            self.assertEqual(os.listdir(directory), [])

            second = spool(
                {"export.length": length}, SpyStartResponse()
            )
            self.assertIsInstance(second, _SpooledResponse)
            self.assertEqual(b"".join(second), expected)
            close_response(second)
            self.assertEqual(os.listdir(directory), [])


class OverlappingDownloadsScenarioTest(unittest.TestCase):
    def test_two_overlapping_exports_and_exactly_one_returned_source_slot(self):
        a_gate = Event()
        a_release = Event()

        class PauseBeforeB:
            closed = 0

            def __iter__(self):
                yield b"aaa"
                a_gate.set()
                if not a_release.wait(5):
                    raise RuntimeError("test did not release A")
                yield b"BBBBB"

            def close(self):
                self.closed += 1

        paused_body = PauseBeforeB()
        export_calls = {"A": 0, "B": 0}

        def app_a(environ, start_response):
            if "export.length" not in environ:
                start_response("200 OK", [("Content-Length", "8")])
                return [b"probe-a!"]
            export_calls["A"] += 1
            start_response("200 OK", [("Content-Length", "8")])
            return paused_body

        def app_b(environ, start_response):
            if "export.length" not in environ:
                start_response("200 OK", [("Content-Length", "8")])
                return [b"probe-b!"]
            export_calls["B"] += 1
            start_response("200 OK", [("Content-Length", "4")])
            return [b"cccc"]

        gate = RollingDrain(
            {"a": 0, "b": 0},
            [
                ("WA", 1, {"a"}, app_a),
                ("WB", 1, {"b"}, app_b),
            ],
        )

        with tempfile.TemporaryDirectory() as directory:
            spool = ExportSpool(gate, directory, 10)
            env_a = {"drain.lane": "a", "export.length": 8}
            env_b = {"drain.lane": "b", "export.length": 4}

            with ThreadPoolExecutor(max_workers=2) as pool:
                a_future = pool.submit(spool, env_a, SpyStartResponse())
                self.assertTrue(a_gate.wait(2))
                try:
                    b_start = SpyStartResponse()
                    b_response = spool(env_b, b_start)
                    self.assertEqual(b_start.status, "200 OK")
                    b_first = next(b_response)
                    self.assertEqual(b_first, b"cccc")

                    a_release.set()
                    a_response = a_future.result(5)
                    a_first = next(a_response)
                    self.assertTrue(b"aaaBBBBB".startswith(a_first))

                    def probe(lane):
                        status, body, _ = invoke_wsgi(
                            spool, {"drain.lane": lane}
                        )
                        return status, body

                    probe_a = probe("a")
                    probe_b = probe("b")
                    successful = [
                        lane for lane, result in (
                            ("a", probe_a), ("b", probe_b)
                        )
                        if result[0] == "200 OK"
                    ]
                    self.assertEqual(len(successful), 1, (probe_a, probe_b))
                    self.assertIn(
                        (probe_a[0], probe_b[0]),
                        {
                            ("200 OK", "503 Service Unavailable"),
                            ("503 Service Unavailable", "200 OK"),
                        },
                    )

                    a_bytes = a_first + b"".join(a_response)
                    a_response.close()
                    b_bytes = b_first + b"".join(b_response)
                    b_response.close()
                finally:
                    a_release.set()

            self.assertEqual(a_bytes, b"aaaBBBBB")
            self.assertEqual(b_bytes, b"cccc")
            self.assertEqual(export_calls, {"A": 1, "B": 1})
            self.assertEqual(spool._budget.used, 0)
            self.assertEqual(os.listdir(directory), [])


class HandoffFailureScenarioTest(unittest.TestCase):
    def _gate_and_spool(self, app, directory):
        gate = RollingDrain(
            {"x": 0}, [("W", 1, {"x"}, app)]
        )
        return gate, ExportSpool(gate, directory, 4)

    def test_source_iteration_error_releases_all_and_next_export_spools(self):
        failing_body = CountedBody(
            [b"abc"], error=RuntimeError("source iteration failed")
        )
        state = {"failed": True, "healthy_body": CountedBody([b"good"])}

        def app(environ, start_response):
            start_response("200 OK", [("Content-Length", "4")])
            if state["failed"]:
                return failing_body
            return state["healthy_body"]

        with tempfile.TemporaryDirectory() as directory:
            gate, spool = self._gate_and_spool(app, directory)
            with self.assertRaisesRegex(RuntimeError, "source iteration failed"):
                spool(
                    {"drain.lane": "x", "export.length": 4},
                    SpyStartResponse(),
                )

            self.assertEqual(failing_body.closed, 1)
            self.assertEqual(spool._budget.used, 0)
            self.assertEqual(os.listdir(directory), [])

            state["failed"] = False
            start_response = SpyStartResponse()
            response = spool(
                {"drain.lane": "x", "export.length": 4}, start_response
            )
            self.assertIsInstance(response, _SpooledResponse)
            self.assertEqual(b"".join(response), b"good")
            close_response(response)
            self.assertEqual(state["healthy_body"].closed, 1)
            self.assertEqual(os.listdir(directory), [])

            self.assertTrue(gate.begin("W"))
            self.assertTrue(gate.wait("W", 2))

    def test_source_cleanup_error_is_propagated_and_releases_slot(self):
        cleanup_body = CountedBody(
            [b"abcd"], close_error=RuntimeError("source cleanup failed")
        )
        healthy_body = CountedBody([b"fine"])
        state = {"failed": True}

        def app(environ, start_response):
            start_response("200 OK", [("Content-Length", "4")])
            return cleanup_body if state["failed"] else healthy_body

        with tempfile.TemporaryDirectory() as directory:
            gate, spool = self._gate_and_spool(app, directory)
            with self.assertRaisesRegex(RuntimeError, "source cleanup failed"):
                spool(
                    {"drain.lane": "x", "export.length": 4},
                    SpyStartResponse(),
                )

            self.assertEqual(cleanup_body.closed, 1)
            self.assertEqual(spool._budget.used, 0)
            self.assertEqual(os.listdir(directory), [])

            state["failed"] = False
            response = spool(
                {"drain.lane": "x", "export.length": 4}, SpyStartResponse()
            )
            self.assertEqual(b"".join(response), b"fine")
            close_response(response)
            self.assertEqual(healthy_body.closed, 1)

            self.assertTrue(gate.begin("W"))
            self.assertTrue(gate.wait("W", 2))

    def test_length_and_header_mismatches_are_value_errors(self):
        cases = [
            ("bad-header", "5", [b"abcd"]),
            ("short-body", "4", [b"abc"]),
            ("long-body", "4", [b"abc", b"de"]),
        ]
        for name, header_length, body_chunks in cases:
            with self.subTest(name=name):
                body = CountedBody(body_chunks)

                def app(environ, start_response, body=body,
                        header_length=header_length):
                    start_response("200 OK", [
                        ("Content-Length", header_length)
                    ])
                    return body

                gate = RollingDrain(
                    {"x": 0}, [("W", 1, {"x"}, app)]
                )
                with tempfile.TemporaryDirectory() as directory:
                    spool = ExportSpool(gate, directory, 4)
                    with self.assertRaises(ValueError):
                        spool(
                            {"drain.lane": "x", "export.length": 4},
                            SpyStartResponse(),
                        )
                    self.assertEqual(body.closed, 1)
                    self.assertTrue(gate.begin("W"))
                    self.assertTrue(gate.wait("W", 2))
                    self.assertEqual(spool._budget.used, 0)
                    self.assertEqual(os.listdir(directory), [])


class LargeFileAndHttpTest(unittest.TestCase):
    def test_generated_large_export_over_loopback_http(self):
        length = 3 * CHUNK + 123
        expected = (bytes((i * 13 + 7) & 0xFF for i in range(4096))
                    * ((length // 4096) + 1))[:length]

        def export_app(environ, start_response):
            start_response("200 OK", [
                ("Content-Length", str(length)),
                ("Content-Type", "application/octet-stream"),
            ])
            return chunks(expected, CHUNK)

        with tempfile.TemporaryDirectory() as directory:
            spool = ExportSpool(export_app, directory, length)

            def server_app(environ, start_response):
                environ["export.length"] = length
                return spool(environ, start_response)

            class ThreadingServer(ThreadingMixIn, WSGIServer):
                daemon_threads = True

            class QuietHandler(WSGIRequestHandler):
                def log_message(self, *args):
                    pass

            with make_server(
                "127.0.0.1", 0, server_app, ThreadingServer, QuietHandler
            ) as httpd:
                port = httpd.server_port
                thread = Thread(
                    target=httpd.serve_forever,
                    kwargs={"poll_interval": 0.02},
                )
                thread.start()
                try:
                    connection = HTTPConnection("127.0.0.1", port, timeout=5)
                    try:
                        connection.request("GET", "/export")
                        response = connection.getresponse()
                        self.assertEqual(response.status, 200)
                        self.assertEqual(response.read(), expected)
                    finally:
                        connection.close()
                finally:
                    httpd.shutdown()
                    thread.join(5)

            # wsgiref closes the iterable just after the framed response ends;
            # wait briefly for that deterministic local cleanup.
            for _ in range(100):
                if not os.listdir(directory):
                    break
                Event().wait(0.01)
            self.assertEqual(os.listdir(directory), [])
            self.assertEqual(spool._budget.used, 0)


if __name__ == "__main__":
    unittest.main()
