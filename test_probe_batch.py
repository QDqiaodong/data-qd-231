"""Tests for the dependency-aware bounded probe batch executor."""
import threading
from threading import Barrier, BrokenBarrierError, Event, Thread
import time
import unittest

from draining import RollingDrain
from probe_batch import ProbeBatch


def _wait(event, timeout=5):
    if not event.wait(timeout):
        raise AssertionError("timed out waiting for test synchronization")


class Body:
    """Closeable WSGI body with scriptable iteration gates and cleanup."""

    def __init__(self, chunks, on_close=None, fail_close=False,
                 close_gate=None):
        self._chunks = list(chunks)
        self._on_close = on_close
        self._fail_close = fail_close
        self._close_gate = close_gate
        self.closed = 0
        self.started = Event()

    def __iter__(self):
        self.started.set()
        for chunk in self._chunks:
            if isinstance(chunk, Event):
                _wait(chunk)
            else:
                yield chunk

    def close(self):
        self.closed += 1
        if self._on_close is not None:
            self._on_close(self)
        if self._close_gate is not None:
            entered, release = self._close_gate
            entered.set()
            _wait(release)
        if self._fail_close:
            raise RuntimeError("scripted cleanup failure")


class ScriptedApp:
    """WSGI app looking up per-path behavior and recording lifecycle."""

    def __init__(self):
        self.scripts = {}
        self.calls = []
        self.bodies = {}

    def add(self, path, chunks, status="200 OK", before_headers=None,
            body_cls=Body, on_close=None, fail_close=False,
            close_gate=None):
        self.scripts[path] = {
            "chunks": chunks, "status": status,
            "before_headers": before_headers, "body_cls": body_cls,
            "on_close": on_close, "fail_close": fail_close,
            "close_gate": close_gate,
        }

    def __call__(self, environ, start_response):
        path = environ["PATH_INFO"]
        self.calls.append(path)
        script = self.scripts[path]
        if script["before_headers"] is not None:
            script["before_headers"](environ)
        length = sum(len(c) for c in script["chunks"]
                     if isinstance(c, (bytes, bytearray)))
        start_response(script["status"],
                       [("Content-Length", str(length))])
        body = script["body_cls"](
            script["chunks"], on_close=script["on_close"],
            fail_close=script["fail_close"],
            close_gate=script["close_gate"],
        )
        self.bodies[path] = body
        return body


def gate_with_three_slots(app):
    return RollingDrain(
        {"batch": 0, "probe": 0},
        [("worker", 3, {"batch", "probe"}, app)],
    )


def five_probe_manifest():
    # H, J1, J2, P, Q with sizes 1, 4, 4, 2, 2; H needs P and Q.
    return [
        ("H", "/h", "probe", {"P", "Q"}, 1),
        ("J1", "/j1", "batch", set(), 4),
        ("J2", "/j2", "batch", set(), 4),
        ("P", "/p", "probe", set(), 2),
        ("Q", "/q", "probe", set(), 2),
    ]


class ValidationTest(unittest.TestCase):
    @staticmethod
    def app(environ, start_response):
        start_response("200 OK", [("Content-Length", "0")])
        return []

    def test_basic_success_in_input_order(self):
        def app(environ, start_response):
            start_response("200 OK", [])
            return [environ["PATH_INFO"].strip("/").encode()]

        manifest = [
            ("a", "/a", "lane", set(), 1),
            ("b", "/b", "lane", set(), 1),
        ]
        stream = ProbeBatch(app, 1, 0).run({}, manifest)
        self.assertEqual(list(stream),
                         [("a", "ok", 200, b"a"), ("b", "ok", 200, b"b")])

    def test_invalid_manifests_and_configs_raise_before_app_calls(self):
        calls = []

        def counting_app(environ, start_response):
            calls.append(environ["PATH_INFO"])
            start_response("200 OK", [])
            return [b""]

        cases = [
            ([], 2, 8),                                    # empty batch
            ([("a", "/a", "lane", set(), 1)], 0, 8),      # parallel zero
            ([("a", "/a", "lane", set(), 1)], True, 8),   # bool parallel
            ([("a", "/a", "lane", set(), 1)], 5, 8),      # parallel too big
            ([("a", "/a", "lane", set(), 1)], 2, -1),     # negative budget
            ([("a", "/a", "lane", set(), 1)], 2, 1.5),    # float budget
            ([("a", "/a", "lane", set(), True)], 2, 8),   # bool size
            ([("a", "/a", "lane", set(), 65537)], 2, 8),  # size too big
            ([("", "/a", "lane", set(), 1)], 2, 8),       # empty id
            ([("x" * 65, "/a", "lane", set(), 1)], 2, 8),  # long id
            ([("a", "a", "lane", set(), 1)], 2, 8),       # relative path
            ([("a", "/a?x=1", "lane", set(), 1)], 2, 8),  # query string
            ([("a", "", "lane", set(), 1)], 2, 8),        # empty path
            ([("a", "/" + "x" * 256, "lane", set(), 1)], 2, 8),  # long path
            ([("a", "/a", "", set(), 1)], 2, 8),          # empty lane
            ([("a", "/a", "y" * 65, set(), 1)], 2, 8),    # long lane
            ([("a", "/a", "lane", ["b"], 1)], 2, 8),      # needs not a set
            ([("a", "/a", "lane", {"b"}, 1)], 2, 8),      # unknown dep
            ([("a", "/a", "lane", {"a"}, 1)], 2, 8),      # self dep
            ([("a", "/a", "lane", set(), 1),
              ("a", "/b", "lane", set(), 1)], 2, 8),      # duplicate id
            ([("a", "/a", "lane", {"b"}, 1),
              ("b", "/b", "lane", {"a"}, 1)], 2, 8),      # cycle
            ([("a", "/a", "lane", set(), 1),
              ("b", "/b", "lane", set(), 1)], 2, "8"),    # str budget
            ("not-a-probe", 2, 8),
        ]
        for probes, parallel, budget in cases:
            with self.subTest(probes=probes):
                with self.assertRaises(ValueError):
                    ProbeBatch(counting_app, parallel, budget).run(
                        {}, probes)
        self.assertEqual(calls, [])

    def test_each_probe_gets_independent_environ_and_template_untouched(self):
        seen = []
        template = {"SERVER_NAME": "ctrl", "custom": object()}

        def app(environ, start_response):
            seen.append(dict(environ))
            start_response("200 OK", [])
            return [b""]

        manifest = [
            ("a", "/a", "lane-a", set(), 0),
            ("b", "/b", "lane-b", set(), 0),
        ]
        list(ProbeBatch(app, 2, 0).run(template, manifest))
        self.assertEqual(len(seen), 2)
        self.assertIsNot(seen[0], seen[1])
        self.assertIsNot(seen[0], template)
        for record, (probe_id, path, lane, _needs, _size) in zip(
                seen, manifest):
            self.assertEqual(record["PATH_INFO"], path)
            self.assertEqual(record["drain.lane"], lane)
            self.assertEqual(record["REQUEST_METHOD"], "GET")
            self.assertEqual(record["SERVER_NAME"], "ctrl")
        self.assertEqual(sorted(template), ["SERVER_NAME", "custom"])
        self.assertNotIn("PATH_INFO", template)


class RealDrainScenarioTest(unittest.TestCase):
    """Scenarios driven through a real three-slot RollingDrain."""

    def test_backward_dependencies_with_narrow_reorder_buffer(self):
        app = ScriptedApp()
        p_enter = Event()
        q_enter = Event()
        both_entered = Barrier(2)
        h_entered = Event()
        j1_release = Event()
        h_snapshot = {}

        def p_before(environ):
            p_enter.set()
            try:
                both_entered.wait(5)
            except BrokenBarrierError:
                raise AssertionError("P and Q did not both enter the app")

        def q_before(environ):
            q_enter.set()
            try:
                both_entered.wait(5)
            except BrokenBarrierError:
                raise AssertionError("P and Q did not both enter the app")

        def h_before(environ):
            h_snapshot["calls"] = list(app.calls)
            h_snapshot["p_closed"] = app.bodies["/p"].closed
            h_snapshot["q_closed"] = app.bodies["/q"].closed
            h_entered.set()

        app.add("/h", [b"h"], before_headers=h_before)
        app.add("/j1", [b"1111", j1_release])
        app.add("/j2", [b"2222"])
        app.add("/p", [b"pp"], before_headers=p_before)
        app.add("/q", [b"qq"], before_headers=q_before)

        gate = gate_with_three_slots(app)
        stream = ProbeBatch(gate, 3, 4).run({}, five_probe_manifest())

        _wait(p_enter)
        _wait(q_enter)
        # Both dependencies are in flight before either is released.
        self.assertEqual(sorted(c for c in app.calls if c in ("/p", "/q")),
                         ["/p", "/q"])

        first = next(stream)  # H cannot start until P and Q are cleaned up
        _wait(h_entered)

        # H started only after P and Q were fully drained and cleaned up,
        # while their results had not been delivered yet (H is first).
        self.assertEqual(h_snapshot["p_closed"], 1)
        self.assertEqual(h_snapshot["q_closed"], 1)
        self.assertEqual(sorted(h_snapshot["calls"]),
                         ["/h", "/p", "/q"])
        # J1/J2 were never entered: their four-byte bodies do not fit beside
        # the reserved P/Q bodies in the four-byte reorder buffer.
        self.assertNotIn("/j1", app.calls)
        self.assertNotIn("/j2", app.calls)
        # H is delivered even though J1's application cannot finish yet.
        self.assertEqual(first, ("H", "ok", 200, b"h"))

        j1_release.set()
        self.assertEqual(next(stream), ("J1", "ok", 200, b"1111"))
        self.assertEqual(next(stream), ("J2", "ok", 200, b"2222"))
        self.assertEqual(next(stream), ("P", "ok", 200, b"pp"))
        self.assertEqual(next(stream), ("Q", "ok", 200, b"qq"))
        with self.assertRaises(StopIteration):
            next(stream)

        # Every probe hit the application exactly once; every body closed once.
        self.assertEqual(sorted(app.calls),
                         ["/h", "/j1", "/j2", "/p", "/q"])
        self.assertTrue(all(body.closed == 1 for body in app.bodies.values()))
        stream.close()

        # The real drain's slots are all usable again.
        self.assertTrue(gate.begin("worker"))
        self.assertTrue(gate.wait("worker", 2))

    def test_budget_six_lets_independent_s_finish_while_head_waits(self):
        app = ScriptedApp()
        h_ready = Event()
        h_release = Event()
        s_done = Event()
        j1_release = Event()

        def h_before(environ):
            h_ready.set()
            _wait(h_release)

        app.add("/h", [b"h"], before_headers=h_before)
        app.add("/j1", [b"1111", j1_release])
        app.add("/j2", [b"2222"])
        app.add("/p", [b"pp"])
        app.add("/q", [b"qq"])
        app.add("/s", [b"ss"],
                on_close=lambda body: s_done.set())

        manifest = five_probe_manifest() + [
            ("S", "/s", "probe", set(), 2)]
        gate = gate_with_three_slots(app)
        stream = ProbeBatch(gate, 3, 6).run({}, manifest)

        # H's app is entered (P and Q finished and cleaned up) but blocks
        # before producing its body.
        _wait(h_ready)
        # The independent S must run, finish and clean up while the first
        # delivery is still waiting on H.
        _wait(s_done)
        self.assertEqual(app.bodies["/s"].closed, 1)
        # J1/J2 (four bytes each) cannot be admitted beside P/Q/S bodies.
        self.assertNotIn("/j1", app.calls)
        self.assertNotIn("/j2", app.calls)

        h_release.set()
        self.assertEqual(next(stream), ("H", "ok", 200, b"h"))
        j1_release.set()
        results = list(stream)
        self.assertEqual([r[0] for r in results],
                         ["J1", "J2", "P", "Q", "S"])
        self.assertEqual(dict((r[0], r[3]) for r in results), {
            "J1": b"1111", "J2": b"2222", "P": b"pp",
            "Q": b"qq", "S": b"ss",
        })
        self.assertTrue(all(body.closed == 1 for body in app.bodies.values()))

    def test_cleanup_failure_blocks_dependents_without_touching_branches(self):
        app = ScriptedApp()
        q_close_entered = Event()
        q_close_release = Event()

        app.add("/h", [b"h"])
        app.add("/j1", [b"1111"])
        app.add("/j2", [b"2222"])
        app.add("/p", [b"pp"])
        # Q produces its two bytes, then fails during cleanup.
        app.add("/q", [b"qq"], fail_close=True,
                close_gate=(q_close_entered, q_close_release))

        gate = gate_with_three_slots(app)
        stream = ProbeBatch(gate, 3, 4).run({}, five_probe_manifest())

        # Q's result cannot be published until its blocking cleanup returns,
        # so collect on another thread while the gate is released here.
        holder = {}

        def collect():
            holder["results"] = list(stream)

        collector = Thread(target=collect)
        collector.start()
        _wait(q_close_entered)
        q_close_release.set()
        collector.join(5)
        self.assertFalse(collector.is_alive())
        results = holder["results"]

        self.assertEqual(results, [
            ("H", "blocked", None, b""),
            ("J1", "ok", 200, b"1111"),
            ("J2", "ok", 200, b"2222"),
            ("P", "ok", 200, b"pp"),
            ("Q", "source_error", None, b""),
        ])
        self.assertEqual(app.bodies["/q"].closed, 1)
        self.assertEqual(app.calls.count("/q"), 1)
        self.assertNotIn("/h", app.calls)
        self.assertIn("/j1", app.calls)
        self.assertIn("/j2", app.calls)
        # The slot is returned despite the failed cleanup.
        self.assertTrue(gate.begin("worker"))
        self.assertTrue(gate.wait("worker", 2))

    def test_three_byte_budget_is_rejected_before_first_app_call(self):
        app = ScriptedApp()
        app.add("/h", [b"h"])
        app.add("/j1", [b"1111"])
        app.add("/j2", [b"2222"])
        app.add("/p", [b"pp"])
        app.add("/q", [b"qq"])
        with self.assertRaises(ValueError):
            ProbeBatch(gate_with_three_slots(app), 3, 3).run(
                {}, five_probe_manifest())
        self.assertEqual(app.calls, [])

    def test_two_chains_together_exceed_budget_but_each_fits_alone(self):
        # H, K, X, Y are zero bytes; P and Q are two bytes each.
        # H -> X -> P and K -> Y -> Q (arrows point at prerequisites).
        manifest = [
            ("H", "/h", "probe", {"X"}, 0),
            ("K", "/k", "probe", {"Y"}, 0),
            ("X", "/x", "probe", {"P"}, 0),
            ("Y", "/y", "probe", {"Q"}, 0),
            ("P", "/p", "probe", set(), 2),
            ("Q", "/q", "probe", set(), 2),
        ]
        calls = []

        def app(environ, start_response):
            calls.append(environ["PATH_INFO"])
            start_response("200 OK", [])
            path = environ["PATH_INFO"]
            return [b"pp" if path == "/p"
                    else b"qq" if path == "/q" else b""]

        # Each chain alone fits in three bytes (one retained two-byte body).
        for chain in ((manifest[0], manifest[2], manifest[4]),
                      (manifest[1], manifest[3], manifest[5])):
            stream = ProbeBatch(app, 2, 3).run({}, chain)
            self.assertEqual([r[1] for r in stream], ["ok"] * 3)
        calls.clear()

        # Delivering K (prefix cut 2) requires both P and Q retained.
        with self.assertRaises(ValueError):
            ProbeBatch(app, 2, 3).run({}, manifest)
        self.assertEqual(calls, [])


class ClassificationAndCloseTest(unittest.TestCase):
    def test_http_503_keeps_status_and_does_not_consume_body(self):
        consumed = []

        class FiveOhThree:
            def __iter__(self):
                consumed.append(True)
                yield b"busy"

            def close(self):
                pass

        def app(environ, start_response):
            start_response("503 Service Unavailable",
                           [("Content-Length", "4")])
            return FiveOhThree()

        stream = ProbeBatch(app, 1, 0).run(
            {}, [("a", "/a", "lane", set(), 0)])
        self.assertEqual(list(stream), [("a", "http_error", 503, b"")])
        self.assertEqual(consumed, [])

    def test_long_body_is_source_error_without_partial_delivery(self):
        def app(environ, start_response):
            start_response("200 OK", [])
            return [b"ab", b"c"]

        stream = ProbeBatch(app, 1, 0).run(
            {}, [("a", "/a", "lane", set(), 2)])
        self.assertEqual(list(stream), [("a", "source_error", None, b"")])

    def test_short_body_is_source_error_and_response_closed(self):
        closed = []

        class Short:
            def __iter__(self):
                yield b"ab"

            def close(self):
                closed.append(1)

        def app(environ, start_response):
            start_response("200 OK", [])
            return Short()

        stream = ProbeBatch(app, 1, 0).run(
            {}, [("a", "/a", "lane", set(), 5)])
        self.assertEqual(list(stream), [("a", "source_error", None, b"")])
        self.assertEqual(closed, [1])

    def test_app_exception_and_iteration_exception_are_source_errors(self):
        def raising_app(environ, start_response):
            start_response("200 OK", [])
            raise RuntimeError("boom")

        stream = ProbeBatch(raising_app, 1, 0).run(
            {}, [("a", "/a", "lane", set(), 0)])
        self.assertEqual(list(stream), [("a", "source_error", None, b"")])

        class BadIter:
            def __iter__(self):
                yield b"x"
                raise ValueError("broken")

            def close(self):
                pass

        def app(environ, start_response):
            start_response("200 OK", [])
            return BadIter()

        stream = ProbeBatch(app, 1, 0).run(
            {}, [("a", "/a", "lane", set(), 1)])
        self.assertEqual(list(stream), [("a", "source_error", None, b"")])

    def test_early_close_skips_unstarted_probes_and_reuses_slots(self):
        app = ScriptedApp()
        release_first = Event()
        first_entered = Event()

        app.add("/a", [b"aa"],
                before_headers=lambda env: (
                    first_entered.set(), _wait(release_first)))
        app.add("/b", [b"bb"])
        app.add("/c", [b"cc"])

        gate = RollingDrain({"lane": 0},
                            [("worker", 2, {"lane"}, app)])
        manifest = [
            ("a", "/a", "lane", set(), 2),
            ("b", "/b", "lane", set(), 2),
            ("c", "/c", "lane", set(), 2),
        ]
        stream = ProbeBatch(gate, 2, 8).run({}, manifest)
        _wait(first_entered)
        stream.close()
        stream.close()  # Idempotent.
        release_first.set()

        with self.assertRaises(StopIteration):
            next(stream)
        self.assertIn("/a", app.calls)
        # Probes already admitted before close() may finish, but the manifest
        # is never continued to completion just to service the close: no path
        # is ever called twice and no extra probes appear afterwards.
        self.assertEqual(sorted(set(app.calls)), sorted(app.calls))
        self.assertTrue(set(app.calls) <= {"/a", "/b", "/c"})
        settled = list(app.calls)
        time.sleep(0.2)
        self.assertEqual(app.calls, settled)

        # All drain slots are available again.
        self.assertTrue(gate.begin("worker"))
        self.assertTrue(gate.wait("worker", 2))

    def test_close_without_pulling_any_result(self):
        app = ScriptedApp()
        entered = Event()
        release = Event()
        app.add("/a", [b"aa"],
                before_headers=lambda env: (entered.set(), _wait(release)))
        app.add("/b", [b"bb"])
        app.add("/c", [b"cc"])

        gate = RollingDrain({"lane": 0},
                            [("worker", 1, {"lane"}, app)])
        stream = ProbeBatch(gate, 1, 8).run(
            {}, [("a", "/a", "lane", set(), 2),
                 ("b", "/b", "lane", set(), 2),
                 ("c", "/c", "lane", set(), 2)])
        _wait(entered)
        stream.close()
        release.set()
        with self.assertRaises(StopIteration):
            next(stream)
        self.assertNotIn("/b", app.calls)
        self.assertNotIn("/c", app.calls)
        self.assertTrue(gate.begin("worker"))
        self.assertTrue(gate.wait("worker", 2))

    def test_failed_prerequisite_blocks_dependents_but_not_independent_tree(self):
        app = ScriptedApp()
        app.add("/p", [b"pp"], fail_close=True)
        app.add("/h", [b"h"])
        app.add("/i", [b"ii"])

        manifest = [
            ("H", "/h", "lane", {"P"}, 1),
            ("I", "/i", "lane", set(), 2),
            ("P", "/p", "lane", set(), 2),
        ]
        stream = ProbeBatch(app, 2, 4).run({}, manifest)
        self.assertEqual(list(stream), [
            ("H", "blocked", None, b""),
            ("I", "ok", 200, b"ii"),
            ("P", "source_error", None, b""),
        ])
        self.assertNotIn("/h", app.calls)
        self.assertEqual(app.calls.count("/p"), 1)

    def test_non_200_dependency_blocks_successors(self):
        app = ScriptedApp()
        app.add("/p", [b""], status="500 Internal Server Error")
        app.add("/h", [b"h"])

        manifest = [
            ("H", "/h", "lane", {"P"}, 1),
            ("P", "/p", "lane", set(), 0),
        ]
        stream = ProbeBatch(app, 1, 0).run({}, manifest)
        self.assertEqual(list(stream), [
            ("H", "blocked", None, b""),
            ("P", "http_error", 500, b""),
        ])
        self.assertNotIn("/h", app.calls)


class ConcurrencyAndLifecycleTest(unittest.TestCase):
    def test_inflight_never_exceeds_max_parallel(self):
        peak = {"value": 0}
        active = {"value": 0}
        lock = threading.Lock()
        entered = []
        release = Event()

        def app(environ, start_response):
            with lock:
                active["value"] += 1
                peak["value"] = max(peak["value"], active["value"])
                entered.append(environ["PATH_INFO"])
            _wait(release)
            with lock:
                active["value"] -= 1
            start_response("200 OK", [("Content-Length", "0")])
            return []

        manifest = [
            (chr(ord("a") + i), "/%d" % i, "lane", set(), 0)
            for i in range(6)
        ]
        stream = ProbeBatch(app, 2, 0).run({}, manifest)
        # Give the two admitted probes time to reach the gate.
        time.sleep(0.3)
        with lock:
            self.assertEqual(active["value"], 2)
            self.assertEqual(peak["value"], 2)
        release.set()
        self.assertEqual([r[1] for r in stream], ["ok"] * 6)
        self.assertEqual(peak["value"], 2)

    def test_wsgi_write_call_is_treated_as_source_error(self):
        def app(environ, start_response):
            write = start_response("200 OK", [])
            write(b"data")
            return []

        stream = ProbeBatch(app, 1, 0).run(
            {}, [("a", "/a", "lane", set(), 4)])
        self.assertEqual(list(stream),
                         [("a", "source_error", None, b"")])

    def test_dependent_starts_only_after_prerequisite_cleanup(self):
        app = ScriptedApp()
        order = []
        p_cleaned = Event()
        h_ready = Event()

        class TrackingBody(Body):
            def close(self):
                super().close()
                order.append("p-close")
                p_cleaned.set()

        def h_before(environ):
            order.append("h-enter")
            self.assertTrue(p_cleaned.is_set())
            h_ready.set()

        app.add("/p", [b"pp"], body_cls=TrackingBody)
        app.add("/h", [b"h"], before_headers=h_before)
        manifest = [
            ("H", "/h", "lane", {"P"}, 1),
            ("P", "/p", "lane", set(), 2),
        ]
        results = list(ProbeBatch(app, 2, 2).run({}, manifest))
        self.assertEqual([r[1] for r in results], ["ok", "ok"])
        self.assertEqual(order, ["p-close", "h-enter"])
        # Exactly one application call per probe.
        self.assertEqual(sorted(app.calls), ["/h", "/p"])

    def test_503_then_slot_is_usable_again_through_real_drain(self):
        state = {"fail": True}

        def switch(environ, start_response):
            if state["fail"]:
                start_response("503 Service Unavailable",
                               [("Content-Length", "0")])
                return []
            start_response("200 OK", [("Content-Length", "1")])
            return [b"z"]

        # A two-slot worker: after the 503 batch releases its response, a
        # follow-up batch must be admitted, proving the slot was returned.
        gate = RollingDrain({"lane": 0},
                            [("worker", 2, {"lane"}, switch)])
        stream = ProbeBatch(gate, 1, 0).run(
            {}, [("a", "/a", "lane", set(), 0)])
        self.assertEqual(list(stream),
                         [("a", "http_error", 503, b"")])

        state["fail"] = False
        stream = ProbeBatch(gate, 1, 0).run(
            {}, [("b", "/b", "lane", set(), 1)])
        self.assertEqual(list(stream),
                         [("b", "ok", 200, b"z")])

    def test_each_response_closed_exactly_once(self):
        app = ScriptedApp()
        for name in ("a", "b", "c"):
            app.add("/" + name, [name.encode()])
        manifest = [
            (name, "/" + name, "lane", set(), 1)
            for name in ("a", "b", "c")
        ]
        list(ProbeBatch(app, 2, 4).run({}, manifest))
        self.assertEqual(
            [body.closed for body in app.bodies.values()], [1, 1, 1])

    def test_zero_reorder_budget_runs_independent_probes_at_cursor(self):
        def app(environ, start_response):
            start_response("200 OK", [])
            return [environ["PATH_INFO"].strip("/").encode() * 3]

        manifest = [(c, "/" + c, "lane", set(), 3) for c in "abcde"]
        stream = ProbeBatch(app, 2, 0).run({}, manifest)
        self.assertEqual(
            list(stream),
            [(c, "ok", 200, c.encode() * 3) for c in "abcde"])

    def test_reorder_budget_boundaries(self):
        def app(environ, start_response):
            start_response("200 OK", [])
            return [b"xx"]

        # A single probe is the delivery cursor and owns its own workspace,
        # so even a zero reorder budget admits it.
        single = [("a", "/a", "lane", set(), 2)]
        list(ProbeBatch(app, 1, 0).run({}, single))

        # A backward dependency forces the two-byte prerequisite to be held
        # in the reorder buffer until the head probe can be delivered.
        backward = [
            ("H", "/h", "lane", {"P"}, 0),
            ("P", "/p", "lane", set(), 2),
        ]
        calls = []

        def counting(environ, start_response):
            calls.append(environ["PATH_INFO"])
            return app(environ, start_response)

        list(ProbeBatch(counting, 1, 2).run({}, backward))
        calls.clear()
        with self.assertRaises(ValueError):
            ProbeBatch(counting, 1, 1).run({}, backward)
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
