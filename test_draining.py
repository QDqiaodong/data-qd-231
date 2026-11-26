from concurrent.futures import ThreadPoolExecutor
from threading import Event
import unittest

from demo import run
from draining import Drain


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
