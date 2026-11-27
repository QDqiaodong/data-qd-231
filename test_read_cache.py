"""Tests for the invalidatable conditional read cache."""

import unittest
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from socketserver import ThreadingMixIn
from threading import Event, Thread
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server

from draining import RollingDrain
from read_cache import ReadCache, MAX_MANAGED_REQUESTS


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


def invoke(app, environ=None):
    env = {"REQUEST_METHOD": "GET"}
    if environ:
        env.update(environ)
    spy = SpyStartResponse()
    response = app(env, spy)
    try:
        body = b"".join(response)
    finally:
        close = getattr(response, "close", None)
        if close is not None:
            close()
    return spy.status, body, list(spy.headers or ())


def etag(rev):
    return '"rev_%d"' % rev


class ManualClock:
    def __init__(self, start=0):
        self.t = start

    def __call__(self):
        return self.t

    def advance(self, seconds):
        self.t += seconds


class ScriptedSource:
    """Versioned origin with blocking hooks and a full request log.

    Each call is logged with the condition seen (or None), and the response
    may be held before its status is produced via ``before_response`` so that
    tests can interleave purge and version changes.
    """

    def __init__(self, versions):
        # versions: {key: (rev, body)}
        self.versions = dict(versions)
        self.calls = []
        self._lock = __import__("threading").RLock()
        self.before_response = None
        self.before_close = None
        self.iter_error = None
        self.close_error = None
        self.force_status = None

    def set_version(self, key, rev, body):
        with self._lock:
            self.versions[key] = (rev, body)

    def wsgi(self, environ, start_response):
        key = environ.get("readcache.key", "<unmarked>")
        condition = environ.get("HTTP_IF_NONE_MATCH")
        record = {"key": key, "condition": condition}
        with self._lock:
            self.calls.append(record)
            hook = self.before_response
        if hook is not None:
            hook(record)
        with self._lock:
            rev, body = self.versions[key]
            force = self.force_status
            iter_error = self.iter_error
            close_error = self.close_error

        own_etag = etag(rev)
        if force is not None:
            start_response(force, [("Content-Length", "3")])
            return [b"bad"]

        if condition is not None:
            if condition == own_etag:
                # Only an exact match yields a 304 from a conforming origin.
                start_response("304 Not Modified", [("ETag", own_etag)])
                return _SourceBody([], None, None)
            # The representation changed: answer with the full new one.
            start_response(
                "200 OK",
                [
                    ("ETag", own_etag),
                    ("Content-Length", str(len(body))),
                    ("Content-Type", "text/plain"),
                ],
            )
            return _SourceBody([body], iter_error, close_error,
                               before_close=self.before_close)

        start_response(
            "200 OK",
            [
                ("ETag", own_etag),
                ("Content-Length", str(len(body))),
                ("Content-Type", "text/plain"),
            ],
        )
        return _SourceBody([body], iter_error, close_error,
                           before_close=self.before_close)


class _SourceBody:
    def __init__(self, chunks, iter_error=None, close_error=None,
                 before_close=None):
        self._chunks = list(chunks)
        self._iter_error = iter_error
        self._close_error = close_error
        self._before_close = before_close
        self.closed = 0

    def __iter__(self):
        for chunk in self._chunks:
            yield chunk
        if self._iter_error is not None:
            raise self._iter_error

    def close(self):
        self.closed += 1
        if self._before_close is not None:
            self._before_close()
        if self._close_error is not None:
            raise self._close_error


def make_drained_app(source):
    """Real RollingDrain with one worker, matching production composition."""
    gate = RollingDrain(
        {"query": 0},
        [("worker-1", 8, {"query"}, source.wsgi)],
    )

    def app(environ, start_response):
        environ["drain.lane"] = "query"
        return gate(environ, start_response)

    return app, gate


def cache_with_drain(source, budget, ttl=100, clock=None):
    clock = clock or ManualClock()
    app, gate = make_drained_app(source)
    return ReadCache(app, budget, ttl, clock), gate, clock


class ConstructionTest(unittest.TestCase):
    def test_validates_arguments(self):
        def app(*_):
            raise AssertionError

        clock = ManualClock()
        for bad_budget in (-1, 16 * 1024 * 1024 + 1, 1.0, "8", None, True):
            with self.assertRaises(ValueError):
                ReadCache(app, bad_budget, 10, clock)
        for bad_ttl in (0, 3601, 10.0, "10", None, True):
            with self.assertRaises(ValueError):
                ReadCache(app, 1024, bad_ttl, clock)
        with self.assertRaises(ValueError):
            ReadCache(None, 1024, 10, clock)
        with self.assertRaises(ValueError):
            ReadCache(app, 1024, 10, None)
        # Bounds are accepted.
        ReadCache(app, 0, 1, clock)
        ReadCache(app, 16 * 1024 * 1024, 3600, clock)


class ClassificationTest(unittest.TestCase):
    def setUp(self):
        self.source = ScriptedSource({"A": (1, b"abcdef"),
                                      "x" * 128: (1, b"abcdef")})
        self.cache, _, _ = cache_with_drain(self.source, 1024)

    def test_unmarked_other_methods_ranges_and_exports_passthrough(self):
        sentinel = object()

        def raw_app(environ, start_response):
            return sentinel

        cache = ReadCache(raw_app, 1024, 10, ManualClock())
        # Unmarked GET.
        self.assertIs(cache({"REQUEST_METHOD": "GET"}, SpyStartResponse()),
                      sentinel)
        # Other methods even with a key.
        self.assertIs(
            cache(
                {"REQUEST_METHOD": "POST", "readcache.key": "A"},
                SpyStartResponse(),
            ),
            sentinel,
        )
        # Range request.
        self.assertIs(
            cache(
                {"REQUEST_METHOD": "GET", "readcache.key": "A",
                 "HTTP_RANGE": "bytes=0-3"},
                SpyStartResponse(),
            ),
            sentinel,
        )
        # Marked export.
        self.assertIs(
            cache(
                {"REQUEST_METHOD": "GET", "readcache.key": "A",
                 "export.length": 6},
                SpyStartResponse(),
            ),
            sentinel,
        )

    def test_invalid_keys_are_passthrough(self):
        sentinel = object()
        cache = ReadCache(lambda *a: sentinel, 1024, 10, ManualClock())
        for key in ("", "x" * 129, 123, b"A", None):
            environ = {"REQUEST_METHOD": "GET"}
            if key is not None:
                environ["readcache.key"] = key
            self.assertIs(cache(environ, SpyStartResponse()), sentinel)

        # A 128-char key is accepted and managed by the real cache.
        status, body, _ = invoke(self.cache, {
            "readcache.key": "x" * 128,
        })
        self.assertEqual(status, "200 OK")

    def test_unsupported_conditionals_passthrough(self):
        sentinel = object()
        cache = ReadCache(lambda *a: sentinel, 1024, 10, ManualClock())
        for raw in ('"two" "tags"', 'W/"weak"', '"bad space"', 'rev_1',
                    '"x"*', '""', '"%s"' % ("a" * 65), 5):
            self.assertIs(
                cache(
                    {"REQUEST_METHOD": "GET", "readcache.key": "A",
                     "HTTP_IF_NONE_MATCH": raw},
                    SpyStartResponse(),
                ),
                sentinel,
                raw,
            )
        # A valid single strong tag is managed.
        status, body, headers = invoke(self.cache, {
            "readcache.key": "A", "HTTP_IF_NONE_MATCH": '"rev_1"',
        })
        self.assertEqual(status, "304 Not Modified")
        self.assertEqual(body, b"")

    def test_caller_environ_is_not_mutated(self):
        environ = {
            "REQUEST_METHOD": "GET", "readcache.key": "A",
            "HTTP_IF_NONE_MATCH": '"rev_other"',
        }
        snapshot = dict(environ)
        invoke(self.cache, environ)
        self.assertEqual(environ, snapshot)
        # The origin call never receives the client's mismatched tag.
        self.assertIsNone(self.source.calls[0]["condition"])


class FreshnessAndValidationTest(unittest.TestCase):
    def setUp(self):
        self.source = ScriptedSource({"A": (1, b"abcdef")})
        self.clock = ManualClock()
        self.cache, _, _ = cache_with_drain(
            self.source, 1024, ttl=10, clock=self.clock
        )

    def test_fresh_hit_does_not_touch_origin_and_local_304_headers(self):
        status, body, headers = invoke(self.cache, {"readcache.key": "A"})
        self.assertEqual((status, body), ("200 OK", b"abcdef"))
        self.assertEqual(len(self.source.calls), 1)

        status, body, headers = invoke(self.cache, {"readcache.key": "A"})
        self.assertEqual((status, body), ("200 OK", b"abcdef"))
        self.assertEqual(len(self.source.calls), 1)  # still fresh

        status, body, headers = invoke(self.cache, {
            "readcache.key": "A", "HTTP_IF_NONE_MATCH": '"rev_1"',
        })
        self.assertEqual(status, "304 Not Modified")
        self.assertEqual(body, b"")
        self.assertEqual(dict(headers)["ETag"], '"rev_1"')
        self.assertEqual(len(self.source.calls), 1)

        # A different client tag returns the full stored 200.
        status, body, _ = invoke(self.cache, {
            "readcache.key": "A", "HTTP_IF_NONE_MATCH": '"rev_9"',
        })
        self.assertEqual((status, body), ("200 OK", b"abcdef"))
        self.assertEqual(len(self.source.calls), 1)

    def test_ttl_boundary(self):
        invoke(self.cache, {"readcache.key": "A"})
        self.assertEqual(len(self.source.calls), 1)
        self.clock.advance(10)  # now == expires_at -> stale
        invoke(self.cache, {"readcache.key": "A"})
        self.assertEqual(len(self.source.calls), 2)
        # Revalidation carried the cached tag, not any client tag.
        self.assertEqual(self.source.calls[-1]["condition"], '"rev_1"')

    def test_stale_revalidation_304_refreshes_and_200_replaces(self):
        invoke(self.cache, {"readcache.key": "A"})
        self.clock.advance(11)

        status, body, _ = invoke(self.cache, {
            "readcache.key": "A", "HTTP_IF_NONE_MATCH": '"rev_1"',
        })
        self.assertEqual(status, "304 Not Modified")
        self.assertEqual(body, b"")
        self.assertEqual(len(self.source.calls), 2)
        # Fresh again after confirmation.
        invoke(self.cache, {"readcache.key": "A"})
        self.assertEqual(len(self.source.calls), 2)

        self.clock.advance(11)
        self.source.set_version("A", 2, b"ghijkl")
        status, body, headers = invoke(self.cache, {
            "readcache.key": "A", "HTTP_IF_NONE_MATCH": '"rev_1"',
        })
        self.assertEqual(status, "200 OK")
        self.assertEqual(body, b"ghijkl")
        self.assertEqual(dict(headers)["ETag"], '"rev_2"')
        # Conditional request used the old cached tag.
        self.assertEqual(self.source.calls[-1]["condition"], '"rev_1"')

    def test_stale_with_mismatched_client_tag_does_not_forward_it(self):
        invoke(self.cache, {"readcache.key": "A"})
        self.clock.advance(11)
        invoke(self.cache, {
            "readcache.key": "A", "HTTP_IF_NONE_MATCH": '"rev_999"',
        })
        self.assertEqual(self.source.calls[-1]["condition"], '"rev_1"')

    def test_unconditional_origin_304_is_contract_error(self):
        # No cache entry -> unconditional fetch; origin wrongly says 304.
        def bad_app(environ, start_response):
            start_response("304 Not Modified", [("ETag", '"rev_1"')])
            return []

        cache = ReadCache(bad_app, 1024, 10, ManualClock())
        with self.assertRaisesRegex(ValueError, "unconditional"):
            invoke(cache, {"readcache.key": "A"})

    def test_conditional_origin_304_with_other_etag_is_contract_error(self):
        invoke(self.cache, {"readcache.key": "A"})
        self.clock.advance(11)

        def mismatching_origin(environ, start_response):
            self.assertIsNotNone(environ.get("HTTP_IF_NONE_MATCH"))
            start_response("304 Not Modified", [("ETag", '"rev_7"')])
            return []

        self.cache.app = mismatching_origin
        with self.assertRaisesRegex(ValueError, "does not match"):
            invoke(self.cache, {"readcache.key": "A"})

    def test_origin_503_is_delivered_and_never_uses_stale_body(self):
        invoke(self.cache, {"readcache.key": "A"})
        self.clock.advance(11)
        self.source.force_status = "503 Service Unavailable"
        status, body, _ = invoke(self.cache, {"readcache.key": "A"})
        self.assertEqual(status, "503 Service Unavailable")
        self.assertEqual(body, b"bad")
        # No cached confirmation: next request still goes to origin.
        invoke(self.cache, {"readcache.key": "A"})
        self.assertGreaterEqual(len(self.source.calls), 3)


class BudgetTest(unittest.TestCase):
    def test_zero_budget_always_passes_through_but_still_revalidates(self):
        source = ScriptedSource({"A": (1, b"abcdef")})
        cache, _, clock = cache_with_drain(source, 0)
        status, body, _ = invoke(cache, {"readcache.key": "A"})
        self.assertEqual(body, b"abcdef")
        invoke(cache, {"readcache.key": "A"})
        self.assertEqual(len(source.calls), 2)  # nothing retained

    def test_body_larger_than_budget_is_delivered_but_not_cached(self):
        source = ScriptedSource({"A": (1, b"abcdef")})
        cache, _, _ = cache_with_drain(source, 4)
        status, body, _ = invoke(cache, {"readcache.key": "A"})
        self.assertEqual(body, b"abcdef")
        invoke(cache, {"readcache.key": "A"})
        self.assertEqual(len(source.calls), 2)
        self.assertEqual(cache._used, 0)

    def test_eviction_reclaims_unreferenced_entries(self):
        source = ScriptedSource({"A": (1, b"abcdef"), "B": (1, b"xyz123")})
        cache, _, _ = cache_with_drain(source, 8)
        invoke(cache, {"readcache.key": "A"})
        self.assertEqual(cache._used, 6)
        invoke(cache, {"readcache.key": "B"})
        self.assertEqual(cache._used, 6)
        # B retained; A evicted.
        invoke(cache, {"readcache.key": "B"})
        self.assertEqual(len(source.calls), 2)
        invoke(cache, {"readcache.key": "A"})
        self.assertEqual(len(source.calls), 3)


class FailureTest(unittest.TestCase):
    def _failing_cache(self, **kwargs):
        source = ScriptedSource({"A": (1, b"abcdef")})
        source.iter_error = kwargs.get("iter_error")
        source.close_error = kwargs.get("close_error")
        cache, _, _ = cache_with_drain(source, 1024)
        return cache, source

    def test_iteration_failure_leaves_no_cacheable_result(self):
        cache, source = self._failing_cache(
            iter_error=RuntimeError("boom"))
        with self.assertRaisesRegex(RuntimeError, "boom"):
            invoke(cache, {"readcache.key": "A"})
        self.assertEqual(cache._used, 0)
        source.iter_error = None
        invoke(cache, {"readcache.key": "A"})
        self.assertEqual(len(source.calls), 2)

    def test_cleanup_failure_leaves_no_cacheable_result(self):
        cache, source = self._failing_cache(
            close_error=RuntimeError("cleanup"))
        with self.assertRaisesRegex(RuntimeError, "cleanup"):
            invoke(cache, {"readcache.key": "A"})
        self.assertEqual(cache._used, 0)
        source.close_error = None
        invoke(cache, {"readcache.key": "A"})
        self.assertEqual(len(source.calls), 2)

    def test_application_exception_propagates_and_frees_managed_slot(self):
        def broken(environ, start_response):
            raise RuntimeError("app down")

        cache = ReadCache(broken, 1024, 10, ManualClock())
        with self.assertRaisesRegex(RuntimeError, "app down"):
            invoke(cache, {"readcache.key": "A"})
        self.assertEqual(cache._managed, 0)
        self.assertNotIn("A", cache._states)

    def test_response_contract_violations_raise_and_cache_nothing(self):
        cases = {
            "duplicate-length": (
                [("ETag", '"rev_1"'), ("Content-Length", "3"),
                 ("Content-Length", "3")],
                [b"abc"],
            ),
            "missing-length": (
                [("ETag", '"rev_1"')], [b"abc"],
            ),
            "short-body": (
                [("ETag", '"rev_1"'), ("Content-Length", "10")], [b"abc"],
            ),
            "bad-etag": (
                [("ETag", "rev_1"), ("Content-Length", "3")], [b"abc"],
            ),
        }
        for name, (headers, chunks) in cases.items():
            with self.subTest(name=name):
                def app(environ, start_response, headers=headers,
                        chunks=chunks):
                    start_response("200 OK", headers)
                    return chunks

                cache = ReadCache(app, 1024, 10, ManualClock())
                with self.assertRaises(ValueError):
                    invoke(cache, {"readcache.key": "A"})
                self.assertEqual(cache._used, 0)
                self.assertNotIn("A", cache._states)

    def test_oversized_body_is_a_value_error(self):
        body = b"x" * 65537

        def app(environ, start_response):
            start_response("200 OK", [
                ("ETag", '"rev_1"'),
                ("Content-Length", str(len(body))),
            ])
            return [body]

        cache = ReadCache(app, 16 * 1024 * 1024, 10, ManualClock())
        with self.assertRaisesRegex(ValueError, "64 KiB"):
            invoke(cache, {"readcache.key": "A"})
        self.assertEqual(cache._used, 0)

    def test_write_callable_is_rejected(self):
        def app(environ, start_response):
            write = start_response(
                "200 OK",
                [("ETag", '"rev_1"'), ("Content-Length", "3")],
            )
            write(b"abc")
            return []

        cache = ReadCache(app, 1024, 10, ManualClock())
        with self.assertRaisesRegex(RuntimeError, "write"):
            invoke(cache, {"readcache.key": "A"})

    def test_non_200_status_cleans_up_state_and_preserves_response(self):
        def app(environ, start_response):
            start_response("404 Not Found", [("Content-Length", "9")])
            return [b"not found"]

        cache = ReadCache(app, 1024, 10, ManualClock())
        status, body, _ = invoke(cache, {"readcache.key": "A"})
        self.assertEqual((status, body), ("404 Not Found", b"not found"))
        self.assertNotIn("A", cache._states)
        self.assertEqual(cache._used, 0)


class NoHistoryGrowthTest(unittest.TestCase):
    def test_purges_and_evictions_do_not_accumulate_tombstones(self):
        source = ScriptedSource({"A": (1, b"abcdef")})
        cache, _, _ = cache_with_drain(source, 1024)
        for rev in range(1, 25):
            source.set_version("A", rev, b"abcdef")
            invoke(cache, {"readcache.key": "A"})
            cache.purge("A")
        # Purging an idle key removes its state entirely; invalidation
        # history never grows with the number of purges.
        self.assertEqual(cache._states, {})
        self.assertEqual(cache._used, 0)
        self.assertEqual(cache._managed, 0)

        # Many distinct one-off keys, all purged after use, leave nothing.
        for i in range(25):
            key = "ephemeral-%d" % i
            source.set_version(key, 1, b"abcdef")
            invoke(cache, {"readcache.key": key})
            cache.purge(key)
        self.assertEqual(cache._states, {})
        self.assertEqual(cache._used, 0)


class ManagedCapTest(unittest.TestCase):
    def test_sixty_four_inflight_limit_then_overflow_passthrough(self):
        entered = Event()
        release = Event()
        calls = []

        def slow_app(environ, start_response):
            calls.append(environ["readcache.key"])
            # Only the admitted managed requests block; the overflow request
            # must be served without waiting on cache capacity.
            if len(calls) <= MAX_MANAGED_REQUESTS:
                entered.set()
                if not release.wait(5):
                    raise RuntimeError("test did not release")
            body = b"abcdef"
            start_response("200 OK", [
                ("ETag", '"rev_1"'),
                ("Content-Length", str(len(body))),
            ])
            return [body]

        cache = ReadCache(slow_app, 4096, 10, ManualClock())

        def blocked_request(key):
            return invoke(cache, {"readcache.key": key})

        with ThreadPoolExecutor(
            max_workers=MAX_MANAGED_REQUESTS + 1
        ) as pool:
            futures = [
                pool.submit(blocked_request, "K%d" % i)
                for i in range(MAX_MANAGED_REQUESTS)
            ]
            self.assertTrue(entered.wait(2))
            self.assertEqual(cache._managed, MAX_MANAGED_REQUESTS)

            # The 65th managed request overflows straight through to the app.
            calls_before = len(calls)
            status, body, _ = invoke(cache, {"readcache.key": "K64"})
            self.assertEqual(body, b"abcdef")
            self.assertEqual(cache._managed, MAX_MANAGED_REQUESTS)
            self.assertEqual(len(calls), calls_before + 1)

            release.set()
            for future in futures:
                self.assertEqual(future.result(5)[1], b"abcdef")
        self.assertEqual(cache._managed, 0)


class PurgeTest(unittest.TestCase):
    def test_purge_missing_key_is_harmless_and_repeatable(self):
        source = ScriptedSource({"A": (1, b"abcdef")})
        cache, _, _ = cache_with_drain(source, 1024)
        cache.purge("nope")
        cache.purge("nope")
        invoke(cache, {"readcache.key": "A"})
        cache.purge("A")
        cache.purge("A")
        invoke(cache, {"readcache.key": "A"})
        self.assertEqual(len(source.calls), 2)

    def test_purge_forces_unconditional_revalidation(self):
        source = ScriptedSource({"A": (1, b"abcdef")})
        cache, _, _ = cache_with_drain(source, 1024)
        invoke(cache, {"readcache.key": "A"})
        cache.purge("A")
        invoke(cache, {
            "readcache.key": "A", "HTTP_IF_NONE_MATCH": '"rev_1"',
        })
        self.assertIsNone(source.calls[-1]["condition"])

    def test_delivered_response_is_not_reclaimed_by_purge(self):
        source = ScriptedSource({"A": (1, b"abcdef")})
        cache, _, _ = cache_with_drain(source, 1024)
        spy = SpyStartResponse()
        response = cache(
            {"REQUEST_METHOD": "GET", "readcache.key": "A"}, spy
        )
        self.assertEqual(next(response), b"abcdef")
        cache.purge("A")
        # The already-committed body still completes for this client.
        self.assertEqual(b"".join(response), b"")
        response.close()


class ScenarioOneTest(unittest.TestCase):
    """Budget holds one version; a blocked 304 pledges A while B is served."""

    def test_single_version_capacity_with_blocked_revalidation(self):
        source = ScriptedSource({"A": (1, b"aaaaaa"), "B": (1, b"bbbbbb")})
        clock = ManualClock()
        cache, gate, _ = cache_with_drain(source, budget=8, ttl=100,
                                          clock=clock)

        # Warm A.
        status, body, _ = invoke(cache, {"readcache.key": "A"})
        self.assertEqual(body, b"aaaaaa")
        self.assertEqual(cache._used, 6)
        self.assertEqual(len(source.calls), 1)

        # Expire A; the next stale request will revalidate.
        clock.advance(101)

        a_entered = Event()
        a_release = Event()

        def hook(record):
            if record["key"] == "A":
                a_entered.set()
                if not a_release.wait(5):
                    raise RuntimeError("test did not release A")

        source.before_response = hook

        def stale_a():
            # No client condition: even after a matching origin 304 the cache
            # must return the full representation, never an empty 304.
            return invoke(cache, {"readcache.key": "A"})

        with ThreadPoolExecutor(max_workers=2) as pool:
            a_future = pool.submit(stale_a)
            self.assertTrue(a_entered.wait(2))
            try:
                # A's body remains pledged inside the budget during the wait.
                self.assertEqual(cache._used, 6)
                a_state = cache._states["A"]
                self.assertEqual(a_state.entry.pledges, 1)

                # B must be served successfully despite the blocked A.
                status_b, body_b, _ = invoke(cache, {
                    "readcache.key": "B"
                })
                self.assertEqual((status_b, body_b), ("200 OK", b"bbbbbb"))

                # Immediately query B again before releasing A.
                status_b2, body_b2, _ = invoke(cache, {
                    "readcache.key": "B"
                })
                self.assertEqual((status_b2, body_b2), ("200 OK", b"bbbbbb"))
            finally:
                a_release.set()

            status_a, body_a, headers_a = a_future.result(5)

        # A receives the full 200 (it had no client condition), never an empty
        # 304 caused by budget pressure; representation selection happens
        # before the client-conditional decision.
        self.assertEqual(status_a, "200 OK")
        self.assertEqual(body_a, b"aaaaaa")
        self.assertEqual(dict(headers_a)["ETag"], '"rev_1"')

        # Both bodies can never sit in the budget at once.  The extra origin
        # probe is allowed to land on either key: with a blocked A pledge the
        # conservative eviction keeps A and re-probes B (2,2); an interleaving
        # that retains B instead puts the extra probe on A (3,1).
        a_calls = [c for c in source.calls if c["key"] == "A"]
        b_calls = [c for c in source.calls if c["key"] == "B"]
        self.assertEqual(len(a_calls) + len(b_calls), 4)
        self.assertIn(
            (len(a_calls), len(b_calls)),
            {(2, 2), (3, 1)},
        )
        self.assertLessEqual(cache._used, 8)

        # The RollingDrain really backed every origin call.
        self.assertTrue(gate.begin("worker-1"))
        self.assertTrue(gate.wait("worker-1", 2))


class ScenarioTwoTest(unittest.TestCase):
    """Same client tag; invalidation flips the downstream decision."""

    def test_purge_during_blocked_304_switches_to_new_representation(self):
        source = ScriptedSource({"A": (1, b"aaaaaa")})
        clock = ManualClock()
        cache, _, _ = cache_with_drain(source, budget=1024, ttl=100,
                                       clock=clock)

        # Warm and prove a fresh hit does not touch the origin.
        invoke(cache, {"readcache.key": "A"})
        invoke(cache, {
            "readcache.key": "A", "HTTP_IF_NONE_MATCH": '"rev_1"',
        })
        self.assertEqual(len(source.calls), 1)

        # Expire; a matching origin 304 yields a downstream 304.
        clock.advance(101)
        status, body, _ = invoke(cache, {
            "readcache.key": "A", "HTTP_IF_NONE_MATCH": '"rev_1"',
        })
        self.assertEqual((status, body), ("304 Not Modified", b""))
        self.assertEqual(source.calls[-1]["condition"], '"rev_1"')

        # Expire again and block the second revalidation.
        clock.advance(101)
        entered = Event()
        release = Event()

        def hook(record):
            entered.set()
            if not release.wait(5):
                raise RuntimeError("test did not release")

        source.before_response = hook

        def stale_request():
            return invoke(cache, {
                "readcache.key": "A", "HTTP_IF_NONE_MATCH": '"rev_1"',
            })

        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(stale_request)
            self.assertTrue(entered.wait(2))
            try:
                # Publish a new representation first, then purge.  purge must
                # not wait for the blocked origin response.
                source.set_version("A", 2, b"BBBBBB")
                purge_done = Event()

                def purge():
                    cache.purge("A")
                    purge_done.set()

                purge_thread = Thread(target=purge)
                purge_thread.start()
                self.assertTrue(purge_done.wait(2))
                purge_thread.join(2)
                self.assertFalse(purge_thread.is_alive())
            finally:
                release.set()

            status, body, headers = future.result(5)

        # The stale 304 cannot confirm anything; a second, unconditional
        # origin call fetches the new representation.
        self.assertEqual(status, "200 OK")
        self.assertEqual(body, b"BBBBBB")
        self.assertEqual(dict(headers)["ETag"], '"rev_2"')
        last_calls = source.calls[-2:]
        self.assertEqual(last_calls[0]["condition"], '"rev_1"')
        self.assertIsNone(last_calls[1]["condition"])
        self.assertEqual(len(source.calls), 4)

        # Next request with the new tag is a local 304.
        status, body, _ = invoke(cache, {
            "readcache.key": "A", "HTTP_IF_NONE_MATCH": '"rev_2"',
        })
        self.assertEqual((status, body), ("304 Not Modified", b""))
        self.assertEqual(len(source.calls), 4)

    def test_late_200_before_purge_boundary_is_rejected(self):
        source = ScriptedSource({"A": (1, b"aaaaaa")})
        clock = ManualClock()
        cache, _, _ = cache_with_drain(source, 1024, ttl=100, clock=clock)
        invoke(cache, {"readcache.key": "A"})
        clock.advance(101)

        entered = Event()
        release = Event()

        def hook(record):
            entered.set()
            if not release.wait(5):
                raise RuntimeError("test did not release")

        source.before_response = hook
        future_calls = []
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(
                invoke, cache, {"readcache.key": "A"}
            )
            self.assertTrue(entered.wait(2))
            try:
                source.set_version("A", 2, b"BBBBBB")
                cache.purge("A")
            finally:
                release.set()
            status, body, headers = future.result(5)

        self.assertEqual(status, "200 OK")
        self.assertEqual(body, b"BBBBBB")
        self.assertEqual(dict(headers)["ETag"], '"rev_2"')
        # The stale entry made the blocked origin call conditional on rev_1;
        # after crossing the purge boundary the recovery was unconditional.
        stale_calls = source.calls[1:]
        self.assertEqual(stale_calls[0]["condition"], '"rev_1"')
        self.assertIsNone(stale_calls[1]["condition"])
        self.assertEqual(len(source.calls), 3)

    def test_recovery_invalidated_again_returns_503_with_two_calls(self):
        source = ScriptedSource({"A": (1, b"aaaaaa")})
        clock = ManualClock()
        cache, _, _ = cache_with_drain(source, 1024, ttl=100, clock=clock)
        invoke(cache, {"readcache.key": "A"})
        clock.advance(101)

        first_entered = Event()
        first_release = Event()
        second_entered = Event()
        second_release = Event()
        calls_seen = []

        def hook(record):
            calls_seen.append(record)
            if len(calls_seen) == 1:
                first_entered.set()
                if not first_release.wait(5):
                    raise RuntimeError("test did not release first")
            else:
                second_entered.set()
                if not second_release.wait(5):
                    raise RuntimeError("test did not release second")

        source.before_response = hook
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(
                invoke, cache,
                {"readcache.key": "A",
                 "HTTP_IF_NONE_MATCH": '"rev_1"'},
            )
            self.assertTrue(first_entered.wait(2))
            try:
                source.set_version("A", 2, b"BBBBBB")
                cache.purge("A")
            finally:
                first_release.set()
            # The recovery (second, unconditional) call is now in flight.
            self.assertTrue(second_entered.wait(2))
            try:
                source.set_version("A", 3, b"CCCCCC")
                cache.purge("A")
            finally:
                second_release.set()
            status, body, _ = future.result(5)

        self.assertEqual(status, "503 Service Unavailable")
        self.assertEqual(body, b"cache invalidated")
        # Warm-up plus exactly two calls for the blocked downstream request;
        # no third origin call is allowed to escape the 503 boundary.
        self.assertEqual(len(source.calls), 3)
        stale_calls = source.calls[1:]
        self.assertEqual(stale_calls[0]["condition"], '"rev_1"')
        self.assertIsNone(stale_calls[1]["condition"])
        # Nothing got repopulated by the rejected recovery, and no invalidation
        # tombstone is retained once the request finishes.
        self.assertNotIn("A", cache._states)
        # A later request starts fresh and can fetch the current version.
        status, body, _ = invoke(cache, {"readcache.key": "A"})
        self.assertEqual((status, body), ("200 OK", b"CCCCCC"))
        self.assertEqual(len(source.calls), 4)


class CompositionTest(unittest.TestCase):
    def test_cache_wraps_export_spool_and_drain_without_breaking_either(self):
        from export_spool import ExportSpool
        import tempfile

        source = ScriptedSource({"A": (1, b"abcdef")})
        app, gate = make_drained_app(source)
        clock = ManualClock()
        with tempfile.TemporaryDirectory() as directory:
            spool = ExportSpool(app, directory, 1024)
            cache = ReadCache(spool, 1024, 10, clock)

            # Cacheable query.
            status, body, _ = invoke(cache, {"readcache.key": "A"})
            self.assertEqual(body, b"abcdef")
            invoke(cache, {"readcache.key": "A"})
            self.assertEqual(len(source.calls), 1)

            # Export requests bypass the cache but still spool through.
            status, body, _ = invoke(cache, {
                "readcache.key": "A", "export.length": 6,
            })
            self.assertEqual(body, b"abcdef")
            self.assertEqual(len(source.calls), 2)

            self.assertTrue(gate.begin("worker-1"))
            self.assertTrue(gate.wait("worker-1", 2))


class LoopbackHttpTest(unittest.TestCase):
    def test_cache_revalidation_and_purge_over_real_http(self):
        source = ScriptedSource({"pub": (1, b"version1")})
        clock = ManualClock()
        cache, _, _ = cache_with_drain(source, 4096, ttl=100, clock=clock)

        def server_app(environ, start_response):
            environ["readcache.key"] = "pub"
            return cache(environ, start_response)

        class ThreadingServer(ThreadingMixIn, WSGIServer):
            daemon_threads = True

        class QuietHandler(WSGIRequestHandler):
            def log_message(self, *args):
                pass

        def get(port, headers=None):
            conn = HTTPConnection("127.0.0.1", port, timeout=5)
            try:
                conn.request("GET", "/pub", headers=headers or {})
                res = conn.getresponse()
                return res.status, res.read(), res.getheader("ETag")
            finally:
                conn.close()

        with make_server("127.0.0.1", 0, server_app,
                         ThreadingServer, QuietHandler) as httpd:
            port = httpd.server_port
            thread = Thread(
                target=httpd.serve_forever,
                kwargs={"poll_interval": 0.02},
            )
            thread.start()
            try:
                status, body, etag_header = get(port)
                self.assertEqual((status, body), (200, b"version1"))
                self.assertEqual(etag_header, '"rev_1"')

                # Conditional GET while fresh is answered without the origin.
                status, body, etag_header = get(
                    port, {"If-None-Match": '"rev_1"'})
                self.assertEqual(status, 304)
                self.assertEqual(body, b"")
                self.assertEqual(etag_header, '"rev_1"')
                self.assertEqual(len(source.calls), 1)

                # Expire, then publish a new version and purge.
                clock.advance(101)
                source.set_version("pub", 2, b"version2")
                cache.purge("pub")

                status, body, etag_header = get(
                    port, {"If-None-Match": '"rev_1"'})
                self.assertEqual((status, body), (200, b"version2"))
                self.assertEqual(etag_header, '"rev_2"')
                self.assertIsNone(source.calls[-1]["condition"])

                status, body, _ = get(
                    port, {"If-None-Match": '"rev_2"'})
                self.assertEqual(status, 304)
                self.assertEqual(body, b"")
            finally:
                httpd.shutdown()
                thread.join(5)


if __name__ == "__main__":
    unittest.main()
