"""Resident breakpoint-cursor handoff scenarios for RollingDrain."""
import unittest
from threading import Event, Thread

from draining import RollingDrain


class SpyStartResponse:
    def __init__(self):
        self.status = None
        self.headers = None

    def __call__(self, status, headers, exc_info=None):
        self.status = status
        self.headers = headers
        self.exc_info = exc_info


def invoke_wsgi(app, lane, resident=None):
    environ = {"drain.lane": lane}
    if resident is not None:
        environ["drain.resident"] = resident
    start_response = SpyStartResponse()
    response = app(environ, start_response)
    body = b"".join(response)
    close = getattr(response, "close", None)
    if close is not None:
        close()
    return start_response.status, body, dict(start_response.headers)


def open_request(app, lane, resident=None):
    environ = {"drain.lane": lane}
    if resident is not None:
        environ["drain.resident"] = resident
    start_response = SpyStartResponse()
    response = app(environ, start_response)
    return start_response, response


class CloseCountBody:
    def __init__(self, chunks=(b"one", b"two")):
        self.chunks = list(chunks)
        self.closed = 0

    def __iter__(self):
        for chunk in self.chunks:
            yield chunk

    def close(self):
        self.closed += 1


class PausingCursorBody:
    """Streams the old cursor, then pauses in close() before writing x1."""

    def __init__(self, store, key, old_value, new_value, paused, release):
        self.store = store
        self.key = key
        self.old_value = old_value
        self.new_value = new_value
        self.paused = paused
        self.release = release
        self.reads = 0

    def __iter__(self):
        self.reads += 1
        yield self.old_value

    def close(self):
        self.paused.set()
        if not self.release.wait(5):
            raise RuntimeError("test did not release response cleanup")
        self.store[self.key] = self.new_value


def _residency_factory(store):
    return (
        lambda key: store[key],
        lambda key, data: store.__setitem__(key, data),
        lambda key: store.pop(key, None),
    )


class ResidentDrainValidationTest(unittest.TestCase):
    @staticmethod
    def app(environ, start_response):
        start_response("200 OK", [])
        return [b"ok"]

    def test_invalid_residency_and_residents_raise_before_callbacks(self):
        calls = []
        callbacks = (
            lambda key: calls.append(("snapshot", key)) or b"",
            lambda key, data: calls.append(("restore", key)),
            lambda key: calls.append(("discard", key)),
        )
        good_workers = [("A", 2, {"a", "b"}, self.app),
                        ("B", 2, {"a", "b"}, self.app)]
        good_residency = {"A": (2,) + callbacks, "B": (2,) + callbacks}

        cases = [
            dict(residency={"missing": (1,) + callbacks}),
            dict(residency={"A": (0,) + callbacks}),
            dict(residency={"A": (9,) + callbacks}),
            dict(residency={"A": (True,) + callbacks}),
            dict(residency={"A": (1,) + (None,) + callbacks[1:]}),
            dict(residency={"A": (1, callbacks[0])}),
            dict(residents=[("", "a", "A")], residency=good_residency),
            dict(residents=[("k" * 65, "a", "A")], residency=good_residency),
            dict(residents=[("x", "a", "A"), ("x", "b", "A")],
                 residency=good_residency),
            dict(residents=[("x", "unknown", "A")], residency=good_residency),
            dict(residents=[("x", "a", "missing")], residency=good_residency),
            dict(residents=[("x", "a", "B")], residency={"A": (1,) + callbacks}),
            dict(residents=[("x", "a", "A")]),
            dict(residents=[("x", "a", "A"), ("y", "b", "A")],
                 residency={"A": (1,) + callbacks, "B": (2,) + callbacks}),
            dict(residents=("not-a-triple",), residency=good_residency),
        ]
        for kwargs in cases:
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    RollingDrain({"a": 0, "b": 0}, good_workers, **kwargs)

        # A lane a worker does not serve.
        with self.assertRaises(ValueError):
            RollingDrain(
                {"a": 0, "b": 0},
                [("A", 2, {"a"}, self.app)],
                residents=[("x", "b", "A")],
                residency={"A": (1,) + callbacks},
            )

        # More than 32 residents, each worker within its own limit.
        many_workers = [("w%d" % i, 1, {"a"}, self.app) for i in range(5)]
        many_residents = [("k%d" % i, "a", "w%d" % (i // 8))
                          for i in range(33)]
        many_residency = {"w%d" % i: (8,) + callbacks for i in range(5)}
        with self.assertRaises(ValueError):
            RollingDrain({"a": 0}, many_workers,
                         residents=many_residents, residency=many_residency)

        self.assertEqual(calls, [], "invalid configuration must not invoke callbacks")

    def test_initial_over_limit_is_rejected(self):
        with self.assertRaises(ValueError):
            RollingDrain(
                {"a": 0},
                [("A", 2, {"a"}, self.app)],
                residents=[("x", "a", "A"), ("y", "a", "A")],
                residency={"A": (1,) + _residency_factory({"x": b"", "y": b""})},
            )


class ResidentRequestSemanticsTest(unittest.TestCase):
    def test_unknown_mismatched_and_busy_markers_do_not_call_app(self):
        calls = []
        stores = {"A": {"x": b"cursor"}}

        def app(environ, start_response):
            calls.append(environ.get("drain.resident"))
            start_response("200 OK", [])
            return [b"A:" + stores["A"].get(environ.get("drain.resident"), b"")]

        gate = RollingDrain(
            {"a": 0, "b": 0},
            [("A", 1, {"a", "b"}, app), ("B", 1, {"a"}, app)],
            residents=[("x", "a", "A")],
            residency={"A": (1,) + _residency_factory(stores["A"]),
                       "B": (1,) + _residency_factory({})},
        )

        # Unknown key, key with a non-string marker, and lane mismatch: 400.
        for marker, lane in (("missing", "a"), (7, "a"), ("x", "b"), ("x", None)):
            status, body, headers = invoke_wsgi(gate, lane, marker)
            self.assertEqual((status, body), ("400 Bad Request",
                                              b"unknown resident"))
            self.assertEqual(dict(headers)["Content-Length"],
                             str(len(b"unknown resident")))
        self.assertEqual(calls, [])

        # A key is only handed off once its holder is already departing.
        self.assertFalse(gate.handoff("x"))
        self.assertEqual(calls, [])

        # A key whose holder is draining: 503 and no app call.
        occupied = open_request(gate, "a", "x")[1]
        self.assertEqual(next(occupied), b"A:cursor")
        self.assertTrue(gate.begin("A"))
        status, body, _ = invoke_wsgi(gate, "a", "x")
        self.assertEqual((status, body), ("503 Service Unavailable",
                                          b"resident unavailable"))
        self.assertEqual(calls, ["x"])
        occupied.close()
        self.assertFalse(gate.wait("A", 0))          # cursor still owned by A
        self.assertEqual(invoke_wsgi(gate, "a", "x")[0],
                         "503 Service Unavailable")
        self.assertEqual(calls, ["x"])
        print("标记非法/不符=400 unknown resident；持有者退场后同键=503，"
              "应用只被调用 %d 次" % len(calls))


class ResidentDrainTwoKeysTest(unittest.TestCase):
    def test_drain_rejected_when_one_free_residency_cannot_hold_both_keys(self):
        calls = []
        stores = {"O": {"x": b"x0", "y": b"y0"}, "F": {}, "A": {}, "Z": {}}

        def app_for(name):
            def app(environ, start_response):
                key = environ.get("drain.resident")
                calls.append((name, key))
                start_response("200 OK", [("Content-Type", "text/plain")])
                if key is None:
                    return [("normal:" + name).encode()]
                return [(name + ":" + stores[name][key].decode()).encode()]
            return app

        residency = {name: (2 if name == "O" else 1,) + _residency_factory(store)
                     for name, store in stores.items()}
        gate = RollingDrain(
            {"a": 0, "b": 0},
            [
                ("O", 2, {"a", "b"}, app_for("O")),
                ("F", 2, {"a", "b"}, app_for("F")),
                ("A", 2, {"a"}, app_for("A")),
                ("Z", 2, {"a"}, app_for("Z")),
            ],
            residents=[("x", "a", "O"), ("y", "b", "O")],
            residency=residency,
        )

        self.assertTrue(gate.begin("A"))
        self.assertTrue(gate.begin("Z"))
        self.assertFalse(gate.begin("O"))
        self.assertFalse(gate.wait("O", 0))

        normal_a = invoke_wsgi(gate, "a")
        normal_b = invoke_wsgi(gate, "b")
        resident_x = invoke_wsgi(gate, "a", "x")
        resident_y = invoke_wsgi(gate, "b", "y")

        self.assertEqual(normal_a[:2], ("200 OK", b"normal:O"))
        self.assertEqual(normal_b[:2], ("200 OK", b"normal:O"))
        self.assertEqual(resident_x[:2], ("200 OK", b"O:x0"))
        self.assertEqual(resident_y[:2], ("200 OK", b"O:y0"))
        print("两键联合: begin(O)=%s, 普通 a/b 落点=%s/%s, x/y 游标=%s/%s, "
              "O 可停机=%s" % (
                  False, normal_a[1].decode(), normal_b[1].decode(),
                  resident_x[1].decode(), resident_y[1].decode(),
                  gate.wait("O", 0)))


class ResidentDrainHandoffRaceTest(unittest.TestCase):
    def test_holder_and_target_both_leaving_with_contended_install(self):
        self._run_contended_install()

    def test_parked_install_blocks_only_its_target_not_unrelated_drains(self):
        stores = {"O": {"x": b"x0", "y": b"y0"}, "F": {}, "A": {}, "E": {}}
        installed = Event()
        release = Event()

        def fail_after_pause(key, data):
            stores["A"][key] = data
            installed.set()
            if not release.wait(5):
                raise RuntimeError("test did not release install")
            raise RuntimeError("target lost eligibility")

        residency = {
            "O": (2,) + _residency_factory(stores["O"]),
            "F": (1,) + _residency_factory(stores["F"]),
            "A": (1, lambda k: b"", fail_after_pause,
                  lambda k: stores["A"].pop(k, None)),
            "E": (1,) + _residency_factory(stores["E"]),
        }
        gate = RollingDrain(
            {"a": 0, "b": 0, "c": 0},
            [
                ("O", 2, {"a", "b"}, lambda e, s: (s("200 OK", []), [b"O"])[1]),
                ("F", 2, {"a", "b"}, lambda e, s: (s("200 OK", []), [b"F"])[1]),
                ("A", 2, {"a"}, lambda e, s: (s("200 OK", []), [b"A"])[1]),
                ("E", 2, {"c"}, lambda e, s: (s("200 OK", []), [b"E"])[1]),
            ],
            residents=[("x", "a", "O"), ("y", "b", "O")],
            residency=residency,
        )
        self.assertTrue(gate.begin("O"))

        results = []
        worker = Thread(target=lambda: results.append(gate.handoff("x")))
        worker.start()
        self.assertTrue(installed.wait(2))

        # E hosts no cursor and is not the install target: the running restore
        # callback must not block its drain.
        self.assertTrue(gate.begin("E"))
        self.assertTrue(gate.wait("E", 0))
        # The install target itself may not drain while it could still write.
        self.assertFalse(gate.begin("A"))

        release.set()
        worker.join(5)
        self.assertEqual(results, [False])
        self.assertNotIn("x", stores["A"])
        self.assertEqual(stores["O"]["x"], b"x0")
        # A is now the only a-capable landing spot left for x alongside F for
        # y, so it must stay serving (a failed install must not strand drains).
        self.assertFalse(gate.begin("A"))
        print("安装挂起时：无关实例 E 可退场并停机，目标 A 被拒；x 仍留 O")
        """Drain-before-install ordering: a departed target is never chosen."""
        stores = {"O": {"x": b"x0"}, "F": {}, "A": {}, "Z": {}}
        residency = {name: (1,) + _residency_factory(store)
                     for name, store in stores.items()}
        residency["O"] = (1,) + _residency_factory(stores["O"])

        def app_for(name):
            def app(environ, start_response):
                key = environ.get("drain.resident")
                start_response("200 OK", [("Content-Type", "text/plain")])
                if key is None:
                    return [("normal:" + name).encode()]
                return [(name + ":" + stores[name][key].decode()).encode()]
            return app

        gate = RollingDrain(
            {"a": 0, "b": 0},
            [
                ("O", 2, {"a", "b"}, app_for("O")),
                ("F", 2, {"a", "b"}, app_for("F")),
                ("A", 2, {"a"}, app_for("A")),
                ("Z", 2, {"a"}, app_for("Z")),
            ],
            residents=[("x", "a", "O")],
            residency=residency,
        )

        self.assertTrue(gate.begin("O"))
        self.assertTrue(gate.begin("A"))      # A leaves before any install
        self.assertTrue(gate.wait("A", 0))
        self.assertTrue(gate.handoff("x"))
        self.assertNotIn("x", stores["O"])
        self.assertNotIn("x", stores["A"])
        status, body, _ = invoke_wsgi(gate, "a", "x")
        self.assertEqual((status, body), ("200 OK", b"F:x0"))
        self.assertTrue(gate.wait("O", 0))
        print("先退场的 A 未被选为目标; x 实际落点=F, 游标=%s" % body.decode())

    def _run_contended_install(self):
        stores = {"O": {"x": b"x0", "y": b"y0"}, "F": {}, "A": {}, "Z": {}}
        calls = []
        attempts = {}
        hooks = {}
        snapshot_calls = []

        pin = {"x": True}
        pinned_bodies = []
        cleanup_paused = Event()
        cleanup_release = Event()
        installed = Event()
        install_release = Event()

        block_y_delete = {"on": False}
        y_delete_entered = Event()
        y_delete_release = Event()

        def app_for(name):
            def app(environ, start_response):
                key = environ.get("drain.resident")
                calls.append((name, key))
                start_response("200 OK", [("Content-Type", "text/plain")])
                if name == "O" and key == "x" and pin["x"]:
                    pin["x"] = False
                    body = PausingCursorBody(
                        stores["O"], "x", ("O:" + stores["O"]["x"].decode()).encode(),
                        b"x1", cleanup_paused, cleanup_release,
                    )
                    pinned_bodies.append(body)
                    return body
                if key is None:
                    return [("normal:" + name).encode()]
                return [(name + ":" + stores[name][key].decode()).encode()]
            return app

        def o_snapshot(key):
            snapshot_calls.append(key)
            return stores["O"][key]

        def o_discard(key):
            if key == "y" and block_y_delete["on"]:
                y_delete_entered.set()
                if not y_delete_release.wait(5):
                    raise RuntimeError("test did not release y delete")
            stores["O"].pop(key, None)

        def make_restore(name):
            def restore(key, data):
                attempts.setdefault(name, []).append((key, data))
                hook = hooks.get(name)
                if hook is not None:
                    hook(name, key, data)
                stores[name][key] = data
            return restore

        def fail_hook(name, key, data):
            # Write a partial copy before failing so the router must clean it.
            stores[name][key] = data[:1]
            raise RuntimeError("partial install")

        def pause_hook(name, key, data):
            stores[name][key] = data
            installed.set()
            if not install_release.wait(5):
                raise RuntimeError("test did not release install")
        def discard_for(name):
            return lambda key: stores[name].pop(key, None)

        residency = {
            "O": (2, o_snapshot, lambda k, d: stores["O"].__setitem__(k, d), o_discard),
            "F": (1,) + (_residency_factory(stores["F"])[0],
                         make_restore("F"), discard_for("F")),
            "A": (1, _residency_factory(stores["A"])[0],
                  make_restore("A"), discard_for("A")),
            "Z": (1, _residency_factory(stores["Z"])[0],
                  make_restore("Z"), discard_for("Z")),
        }

        gate = RollingDrain(
            {"a": 0, "b": 0},
            [
                ("O", 2, {"a", "b"}, app_for("O")),
                ("F", 2, {"a", "b"}, app_for("F")),
                ("A", 2, {"a"}, app_for("A")),
                ("Z", 2, {"a"}, app_for("Z")),
            ],
            residents=[("x", "a", "O"), ("y", "b", "O")],
            residency=residency,
        )

        # The pinned x response streams the old cursor and then parks in cleanup.
        _, pinned = open_request(gate, "a", "x")
        self.assertEqual(next(pinned), b"O:x0")
        closer = Thread(target=pinned.close)
        closer.start()
        self.assertTrue(cleanup_paused.wait(2))
        self.assertEqual(stores["O"]["x"], b"x0")

        self.assertTrue(gate.begin("O"))
        self.assertFalse(gate.handoff("x"))          # cleanup not finished
        self.assertEqual(snapshot_calls, [])         # snapshot must not be read
        status, body, _ = invoke_wsgi(gate, "a", "x")
        self.assertEqual((status, body), ("503 Service Unavailable",
                                          b"resident unavailable"))
        self.assertFalse(gate.wait("O", 0))

        cleanup_release.set()
        closer.join(5)
        self.assertFalse(closer.is_alive())
        self.assertEqual(stores["O"]["x"], b"x1")
        self.assertFalse(gate.wait("O", 0))          # cursors still on O

        # First real handoff: the chosen target fails partway through install.
        # F is skipped (its only residency slot is reserved for y), so the
        # implementation picks one of the a-only workers A/Z.
        hooks["A"] = fail_hook
        hooks["Z"] = fail_hook
        self.assertFalse(gate.handoff("x"))
        targets_tried = [name for name, entries in attempts.items() if entries]
        self.assertEqual(len(targets_tried), 1)       # one candidate per attempt
        first_target = targets_tried[0]
        self.assertIn(first_target, ("A", "Z"))
        self.assertEqual(attempts[first_target], [("x", b"x1")])
        # The partial copy (one byte) written before the error is gone.
        self.assertNotIn("x", stores[first_target])
        self.assertEqual(stores["O"]["x"], b"x1")
        self.assertFalse(gate.wait("O", 0))
        self.assertEqual(invoke_wsgi(gate, "a", "x")[0],
                         "503 Service Unavailable")

        # Retry, parking the chosen a-only target after its copy is written.
        hooks.clear()
        target = first_target
        hooks[target] = pause_hook
        handoff_results = []
        handoff_future = Thread(target=lambda: handoff_results.append(gate.handoff("x")))
        handoff_future.start()
        self.assertTrue(installed.wait(2))

        # Ordinary unmarked traffic still completes while a callback is running.
        self.assertEqual(invoke_wsgi(gate, "a")[:2], ("200 OK", b"normal:F"))
        self.assertEqual(invoke_wsgi(gate, "b")[:2], ("200 OK", b"normal:F"))
        # F's only residency slot must stay reserved for y.
        self.assertFalse(gate.begin("F"))

        drained_target = gate.begin(target)
        if not drained_target:
            install_release.set()
            handoff_future.join(5)
            self.assertEqual(handoff_results, [True])
            destination = target
        else:
            self.assertFalse(gate.wait(target, 0))   # install still may write
            install_release.set()
            handoff_future.join(5)
            self.assertEqual(handoff_results, [False])
            self.assertTrue(gate.wait(target, 0))
            destination = "Z" if target == "A" else "A"
            self.assertTrue(gate.handoff("x"))

        status, body, _ = invoke_wsgi(gate, "a", "x")
        self.assertEqual((status, body), ("200 OK",
                                          (destination + ":x1").encode()))
        self.assertNotIn("x", stores["O"])
        self.assertEqual(sum(1 for name, key in calls if name == "O" and key == "x"), 1)
        self.assertEqual(pinned_bodies[0].reads, 1)  # original response not replayed
        print("竞争后 x 目的地=%s, 游标=%s, 原请求读取次数=%d" % (
            destination, body.decode(), pinned_bodies[0].reads))

        # Move y last; O must stay up while the source delete is still running.
        block_y_delete["on"] = True
        y_future_result = []
        y_thread = Thread(target=lambda: y_future_result.append(gate.handoff("y")))
        y_thread.start()
        self.assertTrue(y_delete_entered.wait(2))
        self.assertFalse(gate.wait("O", 0))
        y_delete_release.set()
        y_thread.join(5)
        self.assertEqual(y_future_result, [True])
        self.assertTrue(gate.wait("O", 0))

        y_status, y_body, _ = invoke_wsgi(gate, "b", "y")
        self.assertEqual((y_status, y_body), ("200 OK", b"F:y0"))
        print("y 目的地=F, 游标=%s, O 可停机=%s" % (
            y_body.decode(), gate.wait("O", 0)))

    def test_handoff_failure_modes_keep_source_and_clean_target(self):
        o_store = {"x": b"x0"}
        t_store = {}
        state = {"snapshot": "raise", "restore": "raise", "discard": "raise"}
        restore_calls = []

        def o_snapshot(key):
            if state["snapshot"] == "raise":
                raise RuntimeError("snapshot failed")
            if state["snapshot"] == "big":
                return b"z" * (64 * 1024 + 1)
            return o_store[key]

        def o_discard(key):
            if state["discard"] == "raise":
                raise RuntimeError("discard failed")
            o_store.pop(key, None)

        def t_restore(key, data):
            restore_calls.append(key)
            if state["restore"] == "raise":
                raise RuntimeError("restore failed")
            t_store[key] = data

        gate = RollingDrain(
            {"a": 0},
            [("O", 2, {"a"}, lambda e, s: (s("200 OK", []), [b"O"])[1]),
             ("T", 2, {"a"}, lambda e, s: (s("200 OK", []), [b"T"])[1])],
            residents=[("x", "a", "O")],
            residency={
                "O": (1, o_snapshot, lambda k, d: o_store.__setitem__(k, d), o_discard),
                "T": (1, lambda k: t_store[k], t_restore, lambda k: t_store.pop(k, None)),
            },
        )
        self.assertTrue(gate.begin("O"))

        with self.assertRaises(KeyError):
            gate.handoff("missing")

        self.assertFalse(gate.handoff("x"))       # snapshot raises
        self.assertEqual(o_store, {"x": b"x0"})
        self.assertNotIn("x", t_store)

        state["snapshot"] = "big"
        self.assertFalse(gate.handoff("x"))       # oversized snapshot
        self.assertEqual(restore_calls, [])
        self.assertNotIn("x", t_store)
        self.assertEqual(o_store, {"x": b"x0"})

        state["snapshot"] = "ok"
        self.assertFalse(gate.handoff("x"))       # restore raises
        self.assertNotIn("x", t_store)
        self.assertEqual(o_store, {"x": b"x0"})

        state["restore"] = "ok"
        self.assertFalse(gate.handoff("x"))       # source discard raises
        self.assertNotIn("x", t_store)
        self.assertEqual(o_store, {"x": b"x0"})
        self.assertFalse(gate.wait("O", 0))

        state["discard"] = "ok"
        self.assertTrue(gate.handoff("x"))
        self.assertEqual(o_store, {})
        self.assertEqual(t_store, {"x": b"x0"})
        self.assertTrue(gate.wait("O", 0))
        print("故障重试后 x 清源=真, 目标副本=%s, O 可停机=%s" % (
            t_store, gate.wait("O", 0)))


class ResidentDrainFallbackTest(unittest.TestCase):
    def test_fallback_slot_is_not_a_residency_slot(self):
        calls = []

        def app_for(name):
            def app(environ, start_response):
                key = environ.get("drain.resident")
                calls.append((name, key))
                start_response("200 OK", [("Content-Type", "text/plain")])
                if key is None:
                    return [name.encode()]
                return [(name + ":cursor").encode()]
            return app

        store = {"x": b"cursor"}
        gate = RollingDrain(
            {"a": 0, "b": 1},
            [
                ("F", 1, {"a", "b"}, app_for("F")),
                ("A", 1, {"a"}, app_for("A")),
            ],
            residents=[("x", "a", "F")],
            residency={"F": (1,) + _residency_factory(store)},
        )

        self.assertEqual(invoke_wsgi(gate, "a")[:2], ("200 OK", b"A"))
        status, body, _ = invoke_wsgi(gate, "a", "x")
        self.assertEqual((status, body), ("503 Service Unavailable",
                                          b"resident unavailable"))
        self.assertEqual(calls, [("A", None)])
        self.assertEqual(store, {"x": b"cursor"})
        print("保底槽: 普通 a 落点=A, 带 x 的 a=%s 且未调用应用" % body.decode())

    def test_duplicate_early_close_and_cleanup_error_free_the_key_slot(self):
        calls = []
        bodies = []

        def app(environ, start_response):
            calls.append(environ.get("drain.resident"))
            start_response("200 OK", [])
            body = CloseCountBody()
            bodies.append(body)
            return body

        store = {"x": b"cursor"}
        gate = RollingDrain(
            {"a": 0},
            [("A", 2, {"a"}, app)],
            residents=[("x", "a", "A")],
            residency={"A": (1,) + _residency_factory(store)},
        )

        first = open_request(gate, "a", "x")[1]
        self.assertEqual(next(first), b"one")
        self.assertEqual(invoke_wsgi(gate, "a", "x")[0],
                         "503 Service Unavailable")
        self.assertEqual(len(calls), 1)
        first.close()
        self.assertEqual(bodies[-1].closed, 1)

        second = open_request(gate, "a", "x")[1]
        self.assertEqual(next(second), b"one")
        second.close()
        self.assertEqual(bodies[-1].closed, 1)

        # Early close without iterating must free the key just the same.
        third = open_request(gate, "a", "x")[1]
        third.close()
        self.assertEqual(bodies[-1].closed, 1)
        fourth = open_request(gate, "a", "x")[1]
        self.assertEqual(next(fourth), b"one")
        fourth.close()

        # A raising close still releases the slot and the same-key admission.
        original = bodies

        class RaisingBody(CloseCountBody):
            def close(self):
                CloseCountBody.close(self)
                raise RuntimeError("close failed")

        def raising_app(environ, start_response):
            calls.append(environ.get("drain.resident"))
            start_response("200 OK", [])
            body = RaisingBody()
            original.append(body)
            return body

        gate._workers["A"].app = raising_app
        fifth = open_request(gate, "a", "x")[1]
        self.assertEqual(next(fifth), b"one")
        with self.assertRaisesRegex(RuntimeError, "close failed"):
            fifth.close()

        gate._workers["A"].app = app
        sixth = open_request(gate, "a", "x")[1]
        self.assertEqual(next(sixth), b"one")
        sixth.close()

        self.assertEqual(len(calls), 6)
        print("同键重复/提前关闭/清理抛错后槽位均恢复, 应用调用=%d" % len(calls))


if __name__ == "__main__":
    unittest.main()
