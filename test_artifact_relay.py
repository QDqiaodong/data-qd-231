"""Tests for the per-block verified artifact relay.

The scenarios use real :class:`draining.RollingDrain` instances in front of
scripted mirror apps so mirror admission, slot ownership and cleanup are
exercised end to end.
"""

import hashlib
import unittest
from threading import Thread

from artifact_relay import ArtifactRelay, TransferInterrupted
from draining import RollingDrain


ARTIFACT = b"abcdef"
BLOCK_BYTES = 1
N_BLOCKS = len(ARTIFACT)
# Config order: A, short mirror X, C, D, B.
WINDOW_SPECS = [("A", 0, 6), ("X", 2, 3), ("C", 2, 4), ("D", 4, 6), ("B", 0, 6)]


def digests_for(artifact, block_bytes):
    return [
        hashlib.sha256(artifact[start:start + block_bytes]).digest()
        for start in range(0, len(artifact), block_bytes)
    ]


class SpyStartResponse:
    def __init__(self):
        self.calls = []

    def __call__(self, status, headers, exc_info=None):
        self.calls.append((status, list(headers)))
        self.status = status
        self.headers = list(headers)
        self.exc_info = exc_info


class MirrorBody:
    """One scripted mirror response: one block per yield, in block order."""

    def __init__(self, hub, name, first, stop, behavior):
        self.hub = hub
        self.name = name
        self.pos = first
        self.stop = stop
        self.behavior = behavior
        self.closed = 0

    def __iter__(self):
        return self

    def __next__(self):
        if self.pos >= self.stop:
            raise StopIteration
        index = self.pos
        if index in self.behavior.get("iter_error", ()):
            self.hub.log.append(("iter-error", self.name, index))
            raise RuntimeError("mirror iteration failed")
        if index in self.behavior.get("early_end", ()):
            self.hub.log.append(("early-end", self.name, index))
            raise StopIteration
        self.pos += 1
        if index in self.behavior.get("corrupt", {}):
            data = self.behavior["corrupt"][index]
        elif index in self.behavior.get("bad_length", {}):
            data = self.behavior["bad_length"][index]
        elif index in self.behavior.get("bad_type", {}):
            data = self.behavior["bad_type"][index]
        else:
            data = self.hub.block_data(index)
        self.hub.log.append(("block", self.name, index))
        return data

    def close(self):
        self.closed += 1
        self.hub.log.append(("close", self.name))
        if self.behavior.get("close_error"):
            raise RuntimeError("mirror close failed")


class MirrorHub:
    """Builds scripted mirror WSGI apps and records every relay interaction."""

    def __init__(self, artifact, block_bytes):
        self.artifact = artifact
        self.block_bytes = block_bytes
        self.log = []
        self.behaviors = {}
        self.open_counts = {}

    def set_behavior(self, name, behaviors):
        """Script one behavior dict per open of ``name``; the last repeats."""
        self.behaviors[name] = list(behaviors)

    def block_data(self, index):
        start = index * self.block_bytes
        return self.artifact[start:start + self.block_bytes]

    def window_bytes(self, first, stop):
        end = min(stop * self.block_bytes, len(self.artifact))
        return end - first * self.block_bytes

    def app(self, name):
        def mirror(environ, start_response):
            first, stop = environ["relay.window"]
            opens = self.open_counts.get(name, 0)
            self.open_counts[name] = opens + 1
            behaviors = self.behaviors.get(name) or [{}]
            behavior = behaviors[min(opens, len(behaviors) - 1)]
            lane = environ.get("drain.lane")
            self.log.append(("open", name, first, stop, lane))
            status = behavior.get("status", "200 OK")
            declared = behavior.get(
                "content_length", self.window_bytes(first, stop))
            start_response(status, [("Content-Length", str(declared))])
            return MirrorBody(self, name, first, stop, behavior)
        return mirror


def build_mirrors(hub, specs=WINDOW_SPECS, capacity=1):
    mirrors = []
    gates = {}
    for name, first, stop in specs:
        gate = RollingDrain(
            {"lane": 0}, [(name, capacity, {"lane"}, hub.app(name))])
        gates[name] = gate
        mirrors.append((name, first, stop, gate))
    return mirrors, gates


def open_events(log):
    return [(event[1], event[2], event[3]) for event in log
            if event[0] == "open"]


def check_compliant_route(test, log, max_opens, max_replays, discarded,
                          total_blocks):
    """Validate a recorded failover route against the relay's invariants.

    ``discarded`` maps ``(mirror, block)`` to how often that block was read
    but not delivered (corrupt blocks, or a tail block whose close failed).
    """
    opens = [event for event in log if event[0] == "open"]
    test.assertLessEqual(len(opens), max_opens)

    # At most one mirror response is held at a time: every open after the
    # first must be preceded by the previous mirror's completed cleanup.
    held = []
    for event in log:
        if event[0] == "open":
            test.assertEqual(
                held, [], "mirror opened before previous cleanup: %r"
                % (event,))
            held.append(event[1])
        elif event[0] == "close":
            test.assertEqual(
                held, [event[1]], "unexpected cleanup event: %r" % (event,))
            held = []

    # Replay quota: re-reads of positions already delivered to the client.
    discarded = dict(discarded)
    delivered = 0
    replays = 0
    for event in log:
        if event[0] != "block":
            continue
        _, name, index = event
        key = (name, index)
        if discarded.get(key):
            discarded[key] -= 1
            continue
        if index < delivered:
            replays += 1
        else:
            test.assertEqual(
                index, delivered, "blocks left the relay out of order")
            delivered += 1
    test.assertLessEqual(replays, max_replays)
    test.assertEqual(delivered, total_blocks)


class ArtifactRelayValidationTest(unittest.TestCase):
    def setUp(self):
        self.digests = digests_for(ARTIFACT, BLOCK_BYTES)
        self.app = lambda environ, start_response: [b""]
        self.mirrors = [("A", 0, 6, self.app)]

    def relay(self, **overrides):
        kwargs = dict(
            block_bytes=BLOCK_BYTES, length=N_BLOCKS, digests=self.digests,
            mirrors=self.mirrors, max_opens=3, max_replay_blocks=2,
        )
        kwargs.update(overrides)
        return ArtifactRelay(**kwargs)

    def test_valid_minimal_configuration(self):
        relay = self.relay()
        self.assertEqual(relay.max_opens, 3)
        self.assertEqual(relay.max_replay_blocks, 2)

    def test_invalid_configurations_raise_value_error(self):
        cases = [
            dict(block_bytes=0), dict(block_bytes=4097),
            dict(block_bytes=True), dict(block_bytes=1.5),
            dict(length=0), dict(length=-1), dict(length=True),
            dict(length=257),  # 257 one-byte blocks exceed the 256 cap
            dict(digests=self.digests[:-1]),
            dict(digests=self.digests + [self.digests[0]]),
            dict(digests=[b"short"] * N_BLOCKS),
            dict(digests=["x" * 32] * N_BLOCKS),
            dict(digests=b"x" * 32),
            dict(mirrors=[]), dict(mirrors=self.mirrors * 9),
            dict(mirrors=[("A", 0, 6)]),
            dict(mirrors=[("", 0, 6, self.app)]),
            dict(mirrors=[("x" * 65, 0, 6, self.app)]),
            dict(mirrors=[(1, 0, 6, self.app)]),
            dict(mirrors=[("A", -1, 6, self.app)]),
            dict(mirrors=[("A", 0, 7, self.app)]),
            dict(mirrors=[("A", 3, 3, self.app)]),
            dict(mirrors=[("A", 4, 3, self.app)]),
            dict(mirrors=[("A", True, 6, self.app)]),
            dict(mirrors=[("A", 0, True, self.app)]),
            dict(mirrors=[("A", 0, 6, None)]),
            dict(mirrors=[("A", 0, 6, self.app), ("A", 0, 6, self.app)]),
            dict(max_opens=0), dict(max_opens=9), dict(max_opens=True),
            dict(max_replay_blocks=-1), dict(max_replay_blocks=257),
            dict(max_replay_blocks=True),
        ]
        for case in cases:
            with self.subTest(case=case):
                with self.assertRaises(ValueError):
                    self.relay(**case)


class ArtifactRelayScenarioTest(unittest.TestCase):
    def setUp(self):
        self.digests = digests_for(ARTIFACT, BLOCK_BYTES)
        self.hub = MirrorHub(ARTIFACT, BLOCK_BYTES)

    def build_relay(self, max_opens, max_replays, capacity=1):
        mirrors, gates = build_mirrors(self.hub, capacity=capacity)
        relay = ArtifactRelay(
            BLOCK_BYTES, N_BLOCKS, self.digests, mirrors,
            max_opens, max_replays,
        )
        return relay, gates

    def start_download(self, relay):
        start_response = SpyStartResponse()
        response = relay({"drain.lane": "lane"}, start_response)
        return response, start_response

    def collect(self, response):
        chunks = []
        while True:
            try:
                chunks.append(next(response))
            except StopIteration:
                break
        return chunks

    def full_download(self, relay):
        response, start_response = self.start_download(relay)
        chunks = self.collect(response)
        response.close()
        self.assertEqual(
            start_response.calls, [("200 OK", [("Content-Length", "6")])])
        return b"".join(chunks)

    # --------------------------------------------------------------
    # Scenario 1: digest mismatch mid-stream, three quota shapes
    # --------------------------------------------------------------
    def test_digest_mismatch_failover_under_three_quota_shapes(self):
        for max_opens, max_replays, expected_route in (
                (3, 2, None),            # any compliant continuation
                (2, 2, [("A", 0, 6), ("B", 0, 6)]),
                (3, 0, [("A", 0, 6), ("C", 2, 4), ("D", 4, 6)])):
            with self.subTest(max_opens=max_opens, max_replays=max_replays):
                self.hub = MirrorHub(ARTIFACT, BLOCK_BYTES)
                self.hub.set_behavior("A", [{"corrupt": {2: b"?"}}])
                relay, _gates = self.build_relay(max_opens, max_replays)

                response, start_response = self.start_download(relay)
                # Nothing is opened before the first pull.
                self.assertEqual(self.hub.log, [])

                # The prefix leaves A in real time, inside the same response.
                self.assertEqual(next(response), b"a")
                self.assertEqual(
                    start_response.calls,
                    [("200 OK", [("Content-Length", "6")])])
                self.assertEqual(next(response), b"b")
                self.assertEqual(
                    [event for event in self.hub.log if event[0] == "block"],
                    [("block", "A", 0), ("block", "A", 1)])

                rest = self.collect(response)
                response.close()
                self.assertEqual(b"ab" + b"".join(rest), ARTIFACT)
                # Exactly one success header for the whole download.
                self.assertEqual(len(start_response.calls), 1)
                # Every mirror saw the caller's lane and its own window.
                for event in self.hub.log:
                    if event[0] == "open":
                        self.assertEqual(event[4], "lane")
                        first, stop = event[2], event[3]
                        self.assertIn(
                            (event[1], first, stop),
                            [(name, f, s) for name, f, s in WINDOW_SPECS])

                check_compliant_route(
                    self, self.hub.log, max_opens, max_replays,
                    discarded={("A", 2): 1}, total_blocks=N_BLOCKS)
                if expected_route is not None:
                    self.assertEqual(
                        open_events(self.hub.log), expected_route)

    # --------------------------------------------------------------
    # Scenario 2: quarantine sticks, iteration failure does not
    # --------------------------------------------------------------
    def test_quarantine_persists_but_iteration_failure_does_not(self):
        # Digest mismatch quarantines A for later downloads.
        self.hub.set_behavior("A", [{"corrupt": {2: b"?"}}, {}])
        relay, _gates = self.build_relay(3, 2)
        self.assertEqual(self.full_download(relay), ARTIFACT)

        self.hub.log.clear()
        self.assertEqual(self.full_download(relay), ARTIFACT)
        self.assertNotIn("A", [event[1] for event in self.hub.log
                               if event[0] == "open"])

        # A mere iteration failure does not quarantine A.
        self.hub = MirrorHub(ARTIFACT, BLOCK_BYTES)
        self.hub.set_behavior("A", [{"iter_error": {2}}, {}])
        relay, _gates = self.build_relay(3, 2)
        self.assertEqual(self.full_download(relay), ARTIFACT)

        self.hub.log.clear()
        self.assertEqual(self.full_download(relay), ARTIFACT)
        opened = [event[1] for event in self.hub.log if event[0] == "open"]
        self.assertEqual(opened, ["A"])
        a_blocks = [event for event in self.hub.log
                    if event[0] == "block" and event[1] == "A"]
        self.assertEqual(len(a_blocks), N_BLOCKS)

    def test_tail_block_waits_for_successful_close(self):
        # A serves six correct blocks but its first close fails.
        self.hub.set_behavior("A", [{"close_error": True}, {}])
        relay, _gates = self.build_relay(3, 1)

        response, start_response = self.start_download(relay)
        chunks = [next(response) for _ in range(5)]
        self.assertEqual(b"".join(chunks), b"abcde")
        self.assertNotIn(("close", "A"), self.hub.log)

        # The last pull re-fetches the tail after the failed close.
        chunks.append(next(response))
        self.assertEqual(b"".join(chunks), ARTIFACT)
        with self.assertRaises(StopIteration):
            next(response)
        response.close()
        self.assertEqual(len(start_response.calls), 1)

        log = self.hub.log
        # A's failing close ran before any replacement was called, and the
        # tail block was re-fetched afterwards -- never delivered early.
        self.assertLess(log.index(("close", "A")),
                        log.index(("open", "D", 4, 6, "lane")))
        self.assertLess(log.index(("block", "D", 5)),
                        log.index(("close", "D")))
        check_compliant_route(
            self, log, 3, 1, discarded={("A", 5): 1},
            total_blocks=N_BLOCKS)

        # A close failure is not corruption: A is not quarantined.
        self.hub.log.clear()
        self.assertEqual(self.full_download(relay), ARTIFACT)
        self.assertEqual(open_events(self.hub.log)[0], ("A", 0, 6))

    def test_quarantine_survives_a_failing_close(self):
        self.hub.set_behavior(
            "A", [{"corrupt": {2: b"?"}, "close_error": True}, {}])
        relay, _gates = self.build_relay(3, 2)
        self.assertEqual(self.full_download(relay), ARTIFACT)

        self.hub.log.clear()
        self.assertEqual(self.full_download(relay), ARTIFACT)
        self.assertNotIn("A", [event[1] for event in self.hub.log
                               if event[0] == "open"])

    # --------------------------------------------------------------
    # Scenario 3: interruption, real 503, downstream close
    # --------------------------------------------------------------
    def test_interrupted_after_prefix_without_faking_completion(self):
        self.hub.set_behavior("A", [{"corrupt": {2: b"?"}}])
        relay, _gates = self.build_relay(2, 0)

        response, start_response = self.start_download(relay)
        self.assertEqual(next(response), b"a")
        self.assertEqual(next(response), b"b")
        with self.assertRaises(TransferInterrupted):
            next(response)
        # No bad block, no error body, no second status afterwards.
        with self.assertRaises(StopIteration):
            next(response)
        response.close()
        self.assertEqual(
            start_response.calls, [("200 OK", [("Content-Length", "6")])])
        self.assertEqual(open_events(self.hub.log), [("A", 0, 6)])
        self.assertNotIn(("block", "B", 0), self.hub.log)

    def test_first_block_corrupt_with_single_open_is_a_real_503(self):
        self.hub.set_behavior("A", [{"corrupt": {0: b"?"}}])
        relay, _gates = self.build_relay(1, 0)

        response, start_response = self.start_download(relay)
        self.assertEqual(next(response), b"artifact unavailable")
        with self.assertRaises(StopIteration):
            next(response)
        response.close()
        self.assertEqual(start_response.calls[0][0],
                         "503 Service Unavailable")
        headers = dict(start_response.calls[0][1])
        self.assertEqual(headers["Content-Length"],
                         str(len(b"artifact unavailable")))
        self.assertEqual(len(start_response.calls), 1)

    def test_uncoverable_artifact_is_503_without_calling_mirrors(self):
        mirrors, _gates = build_mirrors(self.hub, [("X", 2, 3), ("C", 2, 4)])
        relay = ArtifactRelay(
            BLOCK_BYTES, N_BLOCKS, self.digests, mirrors, 3, 2)
        response, start_response = self.start_download(relay)
        self.assertEqual(next(response), b"artifact unavailable")
        with self.assertRaises(StopIteration):
            next(response)
        response.close()
        self.assertEqual(start_response.calls[0][0],
                         "503 Service Unavailable")
        self.assertEqual(self.hub.log, [])

    def test_close_before_any_pull_opens_nothing(self):
        relay, _gates = self.build_relay(3, 2)
        response, start_response = self.start_download(relay)
        response.close()
        response.close()
        self.assertEqual(self.hub.log, [])
        self.assertEqual(start_response.calls, [])

    def test_close_after_prefix_releases_slot_proven_by_drain(self):
        relay, gates = self.build_relay(3, 2)
        response, _start_response = self.start_download(relay)
        self.assertEqual(next(response), b"a")
        self.assertEqual(next(response), b"b")
        events_before = list(self.hub.log)

        response.close()
        response.close()
        # No follow-up requests and no further reads after the close.
        self.assertEqual(self.hub.log[len(events_before):],
                         [("close", "A")])
        # The mirror slot is already back: an immediate drain observes it.
        self.assertTrue(gates["A"].begin("A"))
        self.assertTrue(gates["A"].wait("A", 0))

    def test_close_after_prefix_allows_readmission(self):
        relay, _gates = self.build_relay(3, 2)
        response, _start_response = self.start_download(relay)
        self.assertEqual(next(response), b"a")
        response.close()
        self.assertEqual(self.full_download(relay), ARTIFACT)

    # --------------------------------------------------------------
    # Failure taxonomy: ordinary failures fail over without quarantine
    # --------------------------------------------------------------
    def test_ordinary_failures_exclude_mirror_only_for_this_download(self):
        behaviors = {
            "status": {"status": "503 Service Unavailable"},
            "content_length": {"content_length": 99},
            "iter_error": {"iter_error": {0}},
            "early_end": {"early_end": {1}},
            "bad_length": {"bad_length": {0: b"abc"}},
            "bad_type": {"bad_type": {0: bytearray(b"a")}},
            "close_error": {"close_error": True},
        }
        for kind, behavior in behaviors.items():
            with self.subTest(kind=kind):
                self.hub = MirrorHub(ARTIFACT, BLOCK_BYTES)
                self.hub.set_behavior("A", [behavior, {}])
                relay, _gates = self.build_relay(3, 2)
                self.assertEqual(self.full_download(relay), ARTIFACT)

                self.hub.log.clear()
                self.assertEqual(self.full_download(relay), ARTIFACT)
                self.assertEqual(open_events(self.hub.log)[0], ("A", 0, 6))

    # --------------------------------------------------------------
    # Geometry, environ handling and concurrency
    # --------------------------------------------------------------
    def test_short_tail_block_and_single_block_artifacts(self):
        for artifact, block_bytes in ((b"abcde", 2), (b"z", 4)):
            with self.subTest(artifact=artifact, block_bytes=block_bytes):
                digests = digests_for(artifact, block_bytes)
                n_blocks = len(digests)
                hub = MirrorHub(artifact, block_bytes)
                mirrors, _gates = build_mirrors(
                    hub, [("A", 0, n_blocks)])
                relay = ArtifactRelay(
                    block_bytes, len(artifact), digests, mirrors, 2, 0)
                start_response = SpyStartResponse()
                response = relay({"drain.lane": "lane"}, start_response)
                body = b"".join(list(response))
                response.close()
                self.assertEqual(body, artifact)
                self.assertEqual(
                    start_response.calls,
                    [("200 OK", [("Content-Length", str(len(artifact)))])])
                # The tail block's mirror closed before it was delivered.
                self.assertEqual(
                    hub.log[-2:], [("block", "A", n_blocks - 1),
                                   ("close", "A")])

    def test_caller_environ_is_copied_not_mutated(self):
        relay, _gates = self.build_relay(3, 2)
        environ = {"drain.lane": "lane", "REQUEST_METHOD": "GET"}
        start_response = SpyStartResponse()
        response = relay(environ, start_response)
        self.assertEqual(b"".join(list(response)), ARTIFACT)
        response.close()
        self.assertEqual(
            environ, {"drain.lane": "lane", "REQUEST_METHOD": "GET"})
        self.assertEqual(open_events(self.hub.log), [("A", 0, 6)])

    def test_concurrent_downloads_do_not_interfere(self):
        relay, _gates = self.build_relay(3, 2, capacity=2)
        results = {}
        errors = []

        def download(name):
            try:
                results[name] = self.full_download(relay)
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = [Thread(target=download, args=(i,)) for i in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5)
        self.assertEqual(errors, [])
        self.assertEqual(sorted(results.values()), [ARTIFACT, ARTIFACT])

    def test_quarantine_does_not_abort_already_admitted_responses(self):
        # A serves a healthy first open but corrupts block 3 on its second.
        self.hub.set_behavior("A", [{}, {"corrupt": {3: b"?"}}])
        mirrors, _gates = build_mirrors(
            self.hub, [("A", 0, 6), ("B", 0, 6)], capacity=2)
        relay = ArtifactRelay(
            BLOCK_BYTES, N_BLOCKS, self.digests, mirrors, 4, 6)

        first, _sr1 = self.start_download(relay)
        self.assertEqual(next(first), b"a")
        second, _sr2 = self.start_download(relay)
        self.assertEqual(next(second), b"a")

        # The second download trips the corrupt block and quarantines A.
        self.assertEqual(b"a" + b"".join(self.collect(second)), ARTIFACT)
        second.close()
        self.assertTrue(relay._is_quarantined(0))

        # The first download keeps its admitted response: still verified
        # per block, not aborted, and its healthy copy completes.
        self.assertEqual(b"a" + b"".join(self.collect(first)), ARTIFACT)
        first.close()

        # No later request calls the quarantined mirror again.
        self.hub.log.clear()
        self.assertEqual(self.full_download(relay), ARTIFACT)
        self.assertNotIn("A", [event[1] for event in self.hub.log
                               if event[0] == "open"])


if __name__ == "__main__":
    unittest.main()
