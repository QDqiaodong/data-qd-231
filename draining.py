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
                 "active", "inflight", "draining", "cursor_ops")

    def __init__(self, worker_id, capacity, lanes, lane_mask, app):
        self.worker_id = worker_id
        self.capacity = capacity
        self.lanes = lanes
        self.lane_mask = lane_mask
        self.app = app
        self.active = 0
        self.inflight = {lane: 0 for lane in lanes}
        self.draining = False
        # Number of snapshot/restore/discard callbacks currently touching this
        # worker.  Callbacks run without the router lock held.
        self.cursor_ops = 0


class _Residency:
    __slots__ = ("limit", "snapshot", "restore", "discard")

    def __init__(self, limit, snapshot, restore, discard):
        self.limit = limit
        self.snapshot = snapshot
        self.restore = restore
        self.discard = discard


class _Handoff:
    __slots__ = ("key", "source", "target")

    def __init__(self, key, source, target):
        self.key = key
        self.source = source
        self.target = target


class RollingDrain:
    """Route lanes among workers while preserving their minimum concurrency.

    Alongside normal request slots a worker may be configured with a small
    number of residency slots.  A resident key is a breakpoint cursor that is
    only ever served by the worker that currently owns it.  ``handoff`` moves
    one such cursor to another configured worker before that worker is
    drained.
    """

    _UNKNOWN_LANE_BODY = b"unknown lane"
    _NO_SAFE_SLOT_BODY = b"no safe slot"
    _UNKNOWN_RESIDENT_BODY = b"unknown resident"
    _UNAVAILABLE_RESIDENT_BODY = b"resident unavailable"
    _MAX_SNAPSHOT = 64 * 1024

    def __init__(self, floors, workers, *, residents=(), residency=None):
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

        residency_config = self._parse_residency(residency, workers_by_id)
        resident_lanes = self._parse_residents(
            residents, floor_values, workers_by_id, residency_config
        )

        self._condition = Condition()
        self._lane_order = tuple(lane_order)
        self._floors = floor_values
        self._workers = workers_by_id
        self._worker_order = tuple(worker_order)
        self._residency = residency_config
        self._residents = resident_lanes
        self._owner = {}
        self._busy_keys = set()
        self._handoffs = {}
        for key, (lane, worker_id) in resident_lanes.items():
            self._owner[key] = worker_id

        with self._condition:
            if not self._feasible_locked():
                raise ValueError("initial floors cannot be covered by workers")

    @staticmethod
    def _parse_residency(residency, workers_by_id):
        if residency is None:
            return {}
        try:
            items = list(residency.items())
        except Exception as exc:
            raise ValueError("residency must be a mapping") from exc

        config = {}
        for worker_id, spec in items:
            if worker_id not in workers_by_id:
                raise ValueError("residency for unknown worker: %r" % (worker_id,))
            if not isinstance(spec, (tuple, list)) or len(spec) != 4:
                raise ValueError(
                    "residency entry must be (limit, snapshot, restore, discard)"
                )
            limit, snapshot, restore, discard = spec
            if isinstance(limit, bool) or not isinstance(limit, int):
                raise ValueError("residency limit must be an integer")
            if not 1 <= limit <= 8:
                raise ValueError("residency limit must be between 1 and 8")
            for callback in (snapshot, restore, discard):
                if not callable(callback):
                    raise ValueError("residency callbacks must be callable")
            config[worker_id] = _Residency(limit, snapshot, restore, discard)
        return config

    @staticmethod
    def _parse_residents(residents, floor_values, workers_by_id, residency_config):
        try:
            specs = list(residents)
        except Exception as exc:
            raise ValueError("residents must be an iterable") from exc

        if len(specs) > 32:
            raise ValueError("at most 32 residents are supported")

        parsed = {}
        counts = {}
        for spec in specs:
            if not isinstance(spec, (tuple, list)) or len(spec) != 3:
                raise ValueError("resident must be (key, lane, worker_id)")
            key, lane, worker_id = spec
            if not isinstance(key, str) or not 1 <= len(key) <= 64:
                raise ValueError("resident keys must be 1-64 character strings")
            if key in parsed:
                raise ValueError("duplicate resident key: %r" % (key,))
            if lane not in floor_values:
                raise ValueError("resident uses unknown lane: %r" % (lane,))
            if worker_id not in workers_by_id:
                raise ValueError("resident on unknown worker: %r" % (worker_id,))
            if lane not in workers_by_id[worker_id].lanes:
                raise ValueError(
                    "resident worker %r does not serve lane %r" % (worker_id, lane)
                )
            if worker_id not in residency_config:
                raise ValueError(
                    "resident worker %r has no residency configuration" % (worker_id,)
                )
            counts[worker_id] = counts.get(worker_id, 0) + 1
            parsed[key] = (lane, worker_id)

        for worker_id, count in counts.items():
            if count > residency_config[worker_id].limit:
                raise ValueError(
                    "initial residents exceed residency limit on %r" % (worker_id,)
                )
        return parsed

    def begin(self, worker_id):
        """Atomically drain a worker if remaining guarantees stay feasible."""
        with self._condition:
            worker = self._worker(worker_id)
            if worker.draining:
                return True
            # An incoming handoff is installing a copy on this worker.  Refuse
            # to drain the target while that copy may still be written.
            if self._incoming_handoff_locked(worker_id):
                return False
            if not self._feasible_locked(exclude=worker_id):
                return False
            if not self._resident_feasible_locked(extra_draining=(worker_id,)):
                return False
            worker.draining = True
            self._condition.notify_all()
            return True

    def wait(self, worker_id, timeout=None):
        """Wait for a successful drain, closed responses and cursor cleanup."""
        with self._condition:
            worker = self._worker(worker_id)
            return self._condition.wait_for(
                lambda: self._drained_locked(worker), timeout
            )

    def handoff(self, key):
        """Try to move one resident cursor off its draining worker."""
        with self._condition:
            if key not in self._residents:
                raise KeyError(key)
            source = self._owner[key]
            if not self._workers[source].draining:
                return False
            if key in self._busy_keys or key in self._handoffs:
                return False
            target = self._choose_handoff_target_locked(key)
            if target is None:
                return False
            self._handoffs[key] = _Handoff(key, source, target)
            self._workers[source].cursor_ops += 1
            self._workers[target].cursor_ops += 1

        source_conf = self._residency[source]
        target_conf = self._residency[target]

        try:
            data = source_conf.snapshot(key)
            if not isinstance(data, (bytes, bytearray)):
                raise ValueError("snapshot must return bytes")
            data = bytes(data)
            if len(data) > self._MAX_SNAPSHOT:
                raise ValueError("snapshot exceeds 64 KiB")
        except BaseException:
            self._abort_handoff(key)
            return False

        try:
            target_conf.restore(key, data)
        except BaseException:
            try:
                target_conf.discard(key)
            except BaseException:
                pass
            self._abort_handoff(key)
            return False

        try:
            source_conf.discard(key)
        except BaseException:
            # The cursor must not be reported moved if the source could not be
            # cleared.  Drop the target copy and keep the source authoritative.
            try:
                target_conf.discard(key)
            except BaseException:
                pass
            self._abort_handoff(key)
            return False

        with self._condition:
            self._handoffs.pop(key, None)
            self._owner[key] = target
            self._workers[source].cursor_ops -= 1
            self._workers[target].cursor_ops -= 1
            self._condition.notify_all()
        return True

    def _abort_handoff(self, key):
        with self._condition:
            record = self._handoffs.pop(key, None)
            if record is not None:
                self._workers[record.source].cursor_ops -= 1
                self._workers[record.target].cursor_ops -= 1
            self._condition.notify_all()

    def _worker(self, worker_id):
        try:
            return self._workers[worker_id]
        except KeyError:
            raise KeyError(worker_id) from None
        except TypeError:
            raise KeyError(worker_id) from None

    def __call__(self, environ, start_response):
        if "drain.resident" in environ:
            return self._resident_call(environ, start_response)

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

    def _resident_call(self, environ, start_response):
        key = environ["drain.resident"]
        lane = environ.get("drain.lane")
        if (
            not isinstance(key, str)
            or key not in self._residents
            or not isinstance(lane, str)
            or lane not in self._floors
            or self._residents[key][0] != lane
        ):
            return self._plain_response(
                start_response, "400 Bad Request", self._UNKNOWN_RESIDENT_BODY
            )

        worker_id = self._admit_resident(key, lane)
        if worker_id is None:
            return self._plain_response(
                start_response, "503 Service Unavailable",
                self._UNAVAILABLE_RESIDENT_BODY,
            )

        worker = self._workers[worker_id]
        try:
            body = worker.app(environ, start_response)
        except BaseException:
            self._release_resident(worker_id, lane, key)
            raise

        return _Response(
            body, lambda: self._release_resident(worker_id, lane, key)
        )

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

    def _admit_resident(self, key, lane):
        """Reserve a normal slot on the key's holder only."""
        with self._condition:
            if key in self._handoffs or key in self._busy_keys:
                return None
            worker_id = self._owner[key]
            worker = self._workers[worker_id]
            if worker.draining:
                return None
            if worker.active >= worker.capacity:
                return None

            worker.active += 1
            worker.inflight[lane] += 1
            if self._feasible_locked():
                self._busy_keys.add(key)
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

    def _release_resident(self, worker_id, lane, key):
        with self._condition:
            worker = self._workers[worker_id]
            worker.active -= 1
            worker.inflight[lane] -= 1
            self._busy_keys.discard(key)
            self._condition.notify_all()

    def _incoming_handoff_locked(self, worker_id):
        for record in self._handoffs.values():
            if record.target == worker_id:
                return True
        return False

    def _drained_locked(self, worker):
        if not worker.draining or worker.active != 0 or worker.cursor_ops != 0:
            return False
        for key in self._residents:
            if self._owner[key] == worker.worker_id:
                return False
        return True

    def _choose_handoff_target_locked(self, key):
        lane = self._residents[key][0]
        for worker_id in self._worker_order:
            worker = self._workers[worker_id]
            if worker_id == self._owner[key]:
                continue
            if worker.draining or worker_id not in self._residency:
                continue
            if lane not in worker.lanes:
                continue
            if self._resident_feasible_locked(assign=(key, worker_id)):
                return worker_id
        return None

    def _resident_feasible_locked(self, extra_draining=frozenset(), assign=None):
        """Check that every departing cursor can be placed simultaneously.

        Placed cursors are immovable: formal ownership on a still-serving
        worker, and the reserved target of an in-progress handoff (started, or
        ``assign`` being simulated).  Only cursors held by departing workers
        are matched against the remaining residency slots; each slot accepts
        at most one cursor.
        """
        if not self._residents:
            return True

        draining = set(extra_draining)
        for worker_id in self._worker_order:
            if self._workers[worker_id].draining:
                draining.add(worker_id)

        available = {}
        for worker_id in self._worker_order:
            if worker_id in draining or worker_id not in self._residency:
                continue
            available[worker_id] = self._residency[worker_id].limit

        placed = []
        pending = []
        for key, (lane, _initial) in self._residents.items():
            if assign is not None and assign[0] == key:
                continue
            record = self._handoffs.get(key)
            if record is not None and record.target not in draining:
                placed.append((record.target,))
                continue
            owner = self._owner[key]
            if owner not in draining:
                placed.append((owner,))
                continue
            pending.append((key, lane))

        if assign is not None:
            key, target = assign
            if target in draining:
                return False
            placed.append((target,))

        for (worker_id,) in placed:
            if worker_id not in available:
                return False
            available[worker_id] -= 1

        for count in available.values():
            if count < 0:
                return False

        return self._matching_exists(pending, available)

    def _matching_exists(self, pending, available):
        if not pending:
            return True

        slots = []
        for worker_id in self._worker_order:
            for _ in range(available.get(worker_id, 0)):
                slots.append(worker_id)
        if len(slots) < len(pending):
            return False

        match = [-1] * len(slots)

        def augment(index, seen):
            lane = pending[index][1]
            for slot_index, worker_id in enumerate(slots):
                if seen[slot_index]:
                    continue
                if lane not in self._workers[worker_id].lanes:
                    continue
                seen[slot_index] = True
                if match[slot_index] == -1 or augment(match[slot_index], seen):
                    match[slot_index] = index
                    return True
            return False

        for index in range(len(pending)):
            if not augment(index, [False] * len(slots)):
                return False
        return True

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
