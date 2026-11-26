"""One-way graceful drain and capacity-aware rolling WSGI routing."""
from threading import Condition


class Drain:
    def __init__(self):
        self._gate = Condition()
        self._draining = False
        self._active = 0

    def begin(self):
        """Stop admission. Returns the number still admitted at this instant."""
        with self._gate:
            self._draining = True
            if not self._active:
                self._gate.notify_all()
            return self._active

    def wait(self, timeout=None):
        """Return True when begin() has run and every admitted response has closed."""
        with self._gate:
            return self._gate.wait_for(lambda: self._draining and not self._active, timeout)

    def _enter(self):
        with self._gate:
            if self._draining:
                return False
            self._active += 1
            return True

    def _leave(self):
        with self._gate:
            self._active -= 1
            if self._draining and not self._active:
                self._gate.notify_all()

    def wrap(self, app):
        def middleware(environ, start_response):
            if not self._enter():
                start_response("503 Service Unavailable", [("Content-Type", "text/plain"),
                                                           ("Content-Length", "8")])
                return [b"draining"]
            try:
                body = app(environ, start_response)
            except BaseException:
                self._leave()
                raise
            return _Response(body, self._leave)
        return middleware


class _Response:
    def __init__(self, body, finish):
        self.body = body
        self.finish = finish
        self.iterator = None

    def __iter__(self):
        if self.iterator is None and self.finish is not None:
            try:
                self.iterator = iter(self.body)
            except BaseException:
                self.close()
                raise
        return self

    def __next__(self):
        if self.finish is None:
            raise StopIteration
        try:
            if self.iterator is None:
                iter(self)
            return next(self.iterator)
        except BaseException:
            self.close()
            raise

    def close(self):
        finish, self.finish = self.finish, None
        if finish:
            try:
                closer = getattr(self.body, "close", None)
                if closer is not None:
                    closer()
            finally:
                finish()


class _CloseableList(list):
    """A list response with the optional WSGI close() method."""

    def close(self):
        pass


class _WorkerState:
    __slots__ = ("worker_id", "capacity", "lanes", "lane_mask", "app",
                 "active", "inflight", "draining")

    def __init__(self, worker_id, capacity, lanes, lane_mask, app):
        self.worker_id = worker_id
        self.capacity = capacity
        self.lanes = lanes
        self.lane_mask = lane_mask
        self.app = app
        self.active = 0
        self.inflight = {lane: 0 for lane in lanes}
        self.draining = False


class RollingDrain:
    """Route lanes among workers while preserving their minimum concurrency."""

    _UNKNOWN_LANE_BODY = b"unknown lane"
    _NO_SAFE_SLOT_BODY = b"no safe slot"

    def __init__(self, floors, workers):
        try:
            floor_items = list(floors.items())
        except Exception as exc:
            raise ValueError("floors must be a mapping") from exc

        if not 1 <= len(floor_items) <= 8:
            raise ValueError("between 1 and 8 lanes are required")

        lane_order = []
        floor_values = {}
        lane_index = {}
        for lane, minimum in floor_items:
            if not isinstance(lane, str) or not lane:
                raise ValueError("lane names must be non-empty strings")
            if lane in floor_values:
                raise ValueError("duplicate lane configuration")
            if isinstance(minimum, bool) or not isinstance(minimum, int):
                raise ValueError("lane floors must be integers")
            if not 0 <= minimum <= 64:
                raise ValueError("lane floors must be between 0 and 64")
            lane_index[lane] = len(lane_order)
            lane_order.append(lane)
            floor_values[lane] = minimum

        try:
            worker_specs = list(workers)
        except Exception as exc:
            raise ValueError("workers must be an ordered iterable") from exc

        if not 1 <= len(worker_specs) <= 16:
            raise ValueError("between 1 and 16 workers are required")

        workers_by_id = {}
        worker_order = []
        total_capacity = 0
        for spec in worker_specs:
            if not isinstance(spec, (tuple, list)) or len(spec) != 4:
                raise ValueError("worker must be (id, capacity, lanes, app)")

            worker_id, capacity, raw_lanes, app = spec
            if not isinstance(worker_id, str):
                raise ValueError("worker id must be a string")
            if worker_id in workers_by_id:
                raise ValueError("duplicate worker id: %r" % (worker_id,))
            if isinstance(capacity, bool) or not isinstance(capacity, int):
                raise ValueError("worker capacity must be an integer")
            if not 1 <= capacity <= 8:
                raise ValueError("worker capacity must be between 1 and 8")
            if not callable(app):
                raise ValueError("worker app must be callable")
            if isinstance(raw_lanes, (str, bytes)):
                raise ValueError("worker lanes must be a collection of strings")

            try:
                lanes = set(raw_lanes)
            except Exception as exc:
                raise ValueError("worker lanes must be a collection") from exc

            if not lanes:
                raise ValueError("worker must serve at least one lane")
            for lane in lanes:
                if lane not in floor_values:
                    raise ValueError("worker serves unknown lane: %r" % (lane,))

            total_capacity += capacity
            lane_mask = 0
            for lane in lanes:
                lane_mask |= 1 << lane_index[lane]
            state = _WorkerState(worker_id, capacity, lanes, lane_mask, app)
            workers_by_id[worker_id] = state
            worker_order.append(worker_id)

        if total_capacity > 64:
            raise ValueError("total worker capacity may not exceed 64 slots")

        self._condition = Condition()
        self._lane_order = tuple(lane_order)
        self._floors = floor_values
        self._workers = workers_by_id
        self._worker_order = tuple(worker_order)

        with self._condition:
            if not self._feasible_locked():
                raise ValueError("initial floors cannot be covered by workers")

    def begin(self, worker_id):
        """Atomically drain a worker if remaining guarantees stay feasible."""
        with self._condition:
            worker = self._worker(worker_id)
            if worker.draining:
                return True
            if not self._feasible_locked(exclude=worker_id):
                return False
            worker.draining = True
            self._condition.notify_all()
            return True

    def wait(self, worker_id, timeout=None):
        """Wait for a successful drain and return of all its occupied slots."""
        with self._condition:
            worker = self._worker(worker_id)
            return self._condition.wait_for(
                lambda: worker.draining and worker.active == 0, timeout
            )

    def _worker(self, worker_id):
        try:
            return self._workers[worker_id]
        except KeyError:
            raise KeyError(worker_id) from None
        except TypeError:
            raise KeyError(worker_id) from None

    def __call__(self, environ, start_response):
        lane = environ.get("drain.lane")
        if not isinstance(lane, str) or lane not in self._floors:
            return self._plain_response(
                start_response, "400 Bad Request", self._UNKNOWN_LANE_BODY
            )

        worker_id = self._admit(lane)
        if worker_id is None:
            return self._plain_response(
                start_response, "503 Service Unavailable", self._NO_SAFE_SLOT_BODY
            )

        worker = self._workers[worker_id]
        try:
            body = worker.app(environ, start_response)
        except BaseException:
            self._release(worker_id, lane)
            raise

        return _Response(body, lambda: self._release(worker_id, lane))

    @staticmethod
    def _plain_response(start_response, status, body):
        headers = [
            ("Content-Type", "text/plain"),
            ("Content-Length", str(len(body))),
        ]
        start_response(status, headers)
        return _CloseableList([body])

    def _admit(self, lane):
        """Reserve the first config-order slot whose post-state is safe."""
        with self._condition:
            for worker_id in self._worker_order:
                worker = self._workers[worker_id]
                if worker.draining or lane not in worker.lanes:
                    continue
                if worker.active >= worker.capacity:
                    continue

                worker.active += 1
                worker.inflight[lane] += 1
                if self._feasible_locked():
                    return worker_id

                worker.active -= 1
                worker.inflight[lane] -= 1

            return None

    def _release(self, worker_id, lane):
        with self._condition:
            worker = self._workers[worker_id]
            worker.active -= 1
            worker.inflight[lane] -= 1
            if worker.draining and worker.active == 0:
                self._condition.notify_all()

    def _feasible_locked(self, exclude=None):
        """Check all floor deficits against simultaneously assignable free slots.

        Hall's condition over subsets of lanes is sufficient because every free
        slot in a worker has that worker's whole supported-lane set.
        """
        demands = []
        for lane in self._lane_order:
            inflight = 0
            for worker_id in self._worker_order:
                if worker_id == exclude:
                    continue
                worker = self._workers[worker_id]
                if worker.draining:
                    continue
                inflight += worker.inflight.get(lane, 0)
            demands.append(max(0, self._floors[lane] - inflight))

        lane_count = len(self._lane_order)
        for mask in range(1, 1 << lane_count):
            needed = 0
            bits = mask
            while bits:
                bit = bits & -bits
                needed += demands[bit.bit_length() - 1]
                bits -= bit
            if needed == 0:
                continue

            compatible_slots = 0
            for worker_id in self._worker_order:
                if worker_id == exclude:
                    continue
                worker = self._workers[worker_id]
                if worker.draining:
                    continue
                if worker.lane_mask & mask:
                    compatible_slots += worker.capacity - worker.active

            if needed > compatible_slots:
                return False

        return True
