"""Dependency-aware, buffer-bounded batch execution of read-only WSGI probes.

A :class:`ProbeBatch` runs one manifest of probes against an ordinary WSGI
application (for example a :class:`draining.RollingDrain`).  Probes may depend
on probes that appear later in the manifest; a dependent probe is only started
after every prerequisite response has been fully read *and* cleaned up.

Results are delivered in manifest order through an iterable, closeable result
stream.  Bodies that finished ahead of their delivery position are retained
inside the configured ``reorder_bytes`` budget; the single probe at the
delivery cursor gets its own body workspace.  At most ``max_parallel``
application calls are in flight at any time.
"""

from threading import Condition, Thread

# Upper bound on how long a waiter may rely solely on condition notifications
# before re-evaluating its predicate.  Bounded polling is only a safety net
# against lost or spurious wake-ups; normal scheduling is event driven.
_WAIT_SAFETY_SECONDS = 0.25


class _GuardedCondition:
    """Lock/condition wrapper whose waiters always loop on a predicate.

    Every state transition that may unblock a waiter calls
    :meth:`notify_all` *while holding the lock*.  :meth:`wait_for` combines
    that event-driven wake-up with a bounded safety timeout, so neither a
    notification that races the suspend nor a spurious wake-up can be lost.
    """

    def __init__(self):
        self._cond = Condition()

    def __enter__(self):
        self._cond.__enter__()
        return self

    def __exit__(self, exc_type, exc, tb):
        return self._cond.__exit__(exc_type, exc, tb)

    def notify_all(self):
        self._cond.notify_all()

    def wait_for(self, predicate):
        while not predicate():
            self._cond.wait(timeout=_WAIT_SAFETY_SECONDS)

MAX_PROBES = 16
MAX_PARALLEL = 4
MAX_PROBE_ID = 64
MAX_PATH = 256
MAX_LANE = 64
MAX_BODY = 65536
MAX_REORDER_BYTES = 262144


class _LengthMismatch(Exception):
    """Raised internally when a 200 body exceeds its declared byte size."""


class _StartResponse:
    """Capture the single WSGI status/headers submission of one probe."""

    def __init__(self):
        self.status = None
        self.headers = None
        self.exc_info = None

    def __call__(self, status, headers, exc_info=None):
        self.status = status
        self.headers = headers
        self.exc_info = exc_info

        def write(_data):
            raise RuntimeError("probe batch does not support WSGI write()")

        return write


def _status_code(status):
    try:
        return int(str(status).split(" ", 1)[0])
    except (ValueError, TypeError, IndexError):
        return None


def _close_once(response):
    closer = getattr(response, "close", None)
    if closer is not None:
        closer()


def _close_quietly(response):
    """Cleanup on an already-failed path; a second failure changes nothing."""
    try:
        _close_once(response)
    except Exception:
        pass


def _is_int(value, minimum, maximum):
    return (not isinstance(value, bool) and isinstance(value, int)
            and minimum <= value <= maximum)


def _validate(app, max_parallel, reorder_bytes, probes):
    if not callable(app):
        raise ValueError("app must be callable")
    if not _is_int(max_parallel, 1, MAX_PARALLEL):
        raise ValueError("max_parallel must be an integer between 1 and 4")
    if not _is_int(reorder_bytes, 0, MAX_REORDER_BYTES):
        raise ValueError(
            "reorder_bytes must be an integer between 0 and %d"
            % MAX_REORDER_BYTES
        )

    try:
        manifest = list(probes)
    except TypeError as exc:
        raise ValueError("probes must be an iterable of probe tuples") from exc
    if not 1 <= len(manifest) <= MAX_PROBES:
        raise ValueError("a batch must contain between 1 and %d probes"
                         % MAX_PROBES)

    parsed = []
    ids = set()
    for position, item in enumerate(manifest):
        if not isinstance(item, (tuple, list)) or len(item) != 5:
            raise ValueError(
                "probe at position %d must be (id, path, lane, needs, size)"
                % position
            )
        probe_id, path, lane, needs, size = item

        if not isinstance(probe_id, str) or not probe_id \
                or len(probe_id) > MAX_PROBE_ID:
            raise ValueError(
                "probe id at position %d must be a non-empty string of at "
                "most %d characters" % (position, MAX_PROBE_ID)
            )
        if probe_id in ids:
            raise ValueError("duplicate probe id: %r" % probe_id)
        ids.add(probe_id)

        if not isinstance(path, str) or not path or len(path) > MAX_PATH \
                or not path.startswith("/") or "?" in path:
            raise ValueError(
                "path for probe %r must start with '/', carry no query "
                "string and be at most %d characters"
                % (probe_id, MAX_PATH)
            )
        if not isinstance(lane, str) or not lane or len(lane) > MAX_LANE:
            raise ValueError(
                "lane for probe %r must be a non-empty string of at most %d "
                "characters" % (probe_id, MAX_LANE)
            )
        if not isinstance(needs, (set, frozenset)):
            raise ValueError("needs for probe %r must be a set of ids"
                             % probe_id)
        for dependency in needs:
            if not isinstance(dependency, str):
                raise ValueError(
                    "dependency of probe %r must be a string id" % probe_id
                )
        if not _is_int(size, 0, MAX_BODY):
            raise ValueError(
                "size for probe %r must be an integer between 0 and %d"
                % (probe_id, MAX_BODY)
            )
        parsed.append((probe_id, path, lane, set(needs), size))

    index_by_id = {probe[0]: i for i, probe in enumerate(parsed)}
    need_index = []
    for probe in parsed:
        dependencies = set()
        for dependency in probe[3]:
            if dependency not in index_by_id:
                raise ValueError(
                    "probe %r depends on unknown probe %r"
                    % (probe[0], dependency)
                )
            target = index_by_id[dependency]
            if target == index_by_id[probe[0]]:
                raise ValueError("probe %r cannot depend on itself"
                                 % probe[0])
            dependencies.add(target)
        need_index.append(dependencies)

    ancestors = _ancestor_closure(need_index)
    if ancestors is None:
        raise ValueError("probe dependency graph contains a cycle")

    # Static delivery feasibility: for every input prefix, the probes behind
    # the prefix that must succeed (in the all-success case) to deliver that
    # prefix have to fit into the reorder buffer.
    required_after = []
    for cut in range(len(parsed) + 1):
        required = set()
        for position in range(cut):
            for ancestor in ancestors[position]:
                if ancestor >= cut:
                    required.add(ancestor)
        required_after.append(required)
        buffered = sum(parsed[j][4] for j in required)
        if buffered > reorder_bytes:
            raise ValueError(
                "reorder_bytes=%d cannot hold the %d bytes of probes "
                "positioned after the first %d entries that are required to "
                "deliver that prefix" % (reorder_bytes, buffered, cut)
            )

    return parsed, need_index, ancestors, required_after


def _ancestor_closure(need_index):
    """Return transitive needs closure per probe, or None on a cycle."""
    closures = [None] * len(need_index)
    visiting = [False] * len(need_index)

    def resolve(index):
        if closures[index] is not None:
            return closures[index]
        if visiting[index]:
            return None
        visiting[index] = True
        closure = set()
        for dependency in need_index[index]:
            resolved = resolve(dependency)
            if resolved is None:
                return None
            closure.add(dependency)
            closure.update(resolved)
        visiting[index] = False
        closures[index] = closure
        return closure

    for index in range(len(need_index)):
        if resolve(index) is None:
            return None
    return closures


def _execute_probe(app, template, probe):
    """Run one probe end to end, including WSGI cleanup. Never raises."""
    probe_id, path, lane, _needs, size = probe
    try:
        environ = dict(template)
        environ["REQUEST_METHOD"] = "GET"
        environ["PATH_INFO"] = path
        environ["drain.lane"] = lane

        captured = _StartResponse()
        response = app(environ, captured)
    except Exception:
        return (probe_id, "source_error", None, b"")

    try:
        if captured.status is None:
            _close_quietly(response)
            return (probe_id, "source_error", None, b"")

        code = _status_code(captured.status)
        if code is None:
            _close_quietly(response)
            return (probe_id, "source_error", None, b"")

        if code != 200:
            # Keep the actual status code; the body is never consumed.  A
            # failing cleanup still makes the source unreliable.
            try:
                _close_once(response)
            except Exception:
                return (probe_id, "source_error", None, b"")
            return (probe_id, "http_error", code, b"")

        chunks = []
        total = 0
        try:
            iterator = iter(response)
            while True:
                try:
                    chunk = next(iterator)
                except StopIteration:
                    break
                total += len(chunk)
                chunks.append(bytes(chunk))
                if total > size:
                    raise _LengthMismatch()
        except Exception:
            _close_quietly(response)
            return (probe_id, "source_error", None, b"")

        if total != size:
            _close_quietly(response)
            return (probe_id, "source_error", None, b"")

        try:
            _close_once(response)
        except Exception:
            return (probe_id, "source_error", None, b"")

        return (probe_id, "ok", 200, b"".join(chunks))
    except Exception:
        _close_quietly(response)
        return (probe_id, "source_error", None, b"")


class _ResultStream:
    """Ordered, closeable delivery view over one batch."""

    def __init__(self, batch):
        self._batch = batch

    def __iter__(self):
        return self

    def __next__(self):
        return self._batch.next_result()

    def close(self):
        self._batch.close()


class ProbeBatch:
    """Execute bounded, dependency-aware read-only probe batches."""

    def __init__(self, app, max_parallel, reorder_bytes):
        self._app = app
        self._max_parallel = max_parallel
        self._reorder_bytes = reorder_bytes

    def run(self, environ, probes):
        if not hasattr(environ, "keys") or not hasattr(environ, "__getitem__"):
            raise ValueError("environ must be a WSGI environ mapping")
        parsed, need_index, _ancestors, required_after = _validate(
            self._app, self._max_parallel, self._reorder_bytes, probes
        )
        batch = _Batch(
            self._app, self._max_parallel, self._reorder_bytes,
            environ, parsed, need_index, required_after,
        )
        batch.start()
        return _ResultStream(batch)


class _Batch:
    def __init__(self, app, max_parallel, reorder_bytes, env_template,
                 manifest, need_index, required_after):
        self._app = app
        self._max_parallel = max_parallel
        self._reorder_bytes = reorder_bytes
        self._env_template = env_template
        self._manifest = manifest
        self._need_index = need_index
        self._required_after = required_after

        self._cond = _GuardedCondition()
        # Full result tuples awaiting delivery, keyed by manifest index; an
        # entry is popped when the controller consumes it.
        self._results = {}
        # Outcome strings ("ok"/"http_error"/"source_error"/"blocked") kept
        # for the whole batch, including entries already delivered, so
        # dependency checks outlive the delivery pop.
        self._outcomes = {}
        self._reserved = set()
        self._used = 0
        self._inflight = 0
        self._cursor = 0
        self._closed = False
        # Number of probes whose terminal result has not been published yet.
        # Hits zero together with the last result so a fully consumed stream
        # ends instead of waiting for more.
        self._remaining = len(manifest)
        self._threads = []

    def _bump_locked(self):
        self._cond.notify_all()

    def _publish_locked(self, index, result):
        if index in self._outcomes:
            return
        self._outcomes[index] = result[1]
        self._results[index] = result
        self._remaining -= 1

    def _wait_change_locked(self, ready):
        """Wait until ``ready()`` holds or the batch closes."""
        self._cond.wait_for(lambda: self._closed or ready())

    def start(self):
        for index in range(len(self._manifest)):
            thread = Thread(
                target=self._run_probe, args=(index,),
                name="probe-%d" % index, daemon=True,
            )
            self._threads.append(thread)
            thread.start()

    # ------------------------------------------------------------------
    # Consumer side
    # ------------------------------------------------------------------
    def next_result(self):
        with self._cond:
            self._wait_change_locked(
                lambda: self._cursor in self._results
                or self._remaining == 0)
            if self._closed or self._cursor not in self._results:
                raise StopIteration()

            result = self._results.pop(self._cursor)
            self._release_reservation_locked(self._cursor)
            self._cursor += 1
            # The new delivery cursor owns the exempt body workspace, so any
            # reservation its probe may still hold is returned immediately.
            if self._cursor < len(self._manifest):
                self._release_reservation_locked(self._cursor)
            self._bump_locked()
            return result

    def close(self):
        with self._cond:
            if self._closed:
                return
            self._closed = True
            self._bump_locked()
            threads = list(self._threads)
        # Application calls already in flight are allowed to return before we
        # clean up; no new probe may start after the flag was set.
        for thread in threads:
            thread.join()
        with self._cond:
            self._results.clear()
            self._outcomes.clear()
            self._reserved.clear()
            self._used = 0
            self._remaining = 0
            self._bump_locked()

    # ------------------------------------------------------------------
    # Worker side
    # ------------------------------------------------------------------
    def _run_probe(self, index):
        try:
            self._admit_and_run(index)
        except Exception:
            # A bookkeeping failure must never kill a worker silently: fall
            # back to a terminal source error so delivery can continue.
            with self._cond:
                if index not in self._outcomes:
                    self._release_reservation_locked(index)
                    probe_id = self._manifest[index][0]
                    self._publish_locked(
                        index, (probe_id, "source_error", None, b""))
                    self._propagate_blocks_locked()
                    self._bump_locked()

    def _admit_and_run(self, index):
        # Phase 1: wait under the scheduling lock until this probe may start.
        # No permit is held across these waits, so nothing has to be undone
        # when the batch closes or a prerequisite fails while waiting.
        with self._cond:
            while True:
                if self._closed:
                    return
                if not self._deps_terminal_locked(index):
                    if index in self._outcomes:
                        return
                    self._wait_change_locked(
                        lambda index=index:
                            self._deps_terminal_locked(index))
                    continue
                if self._any_dep_failed_locked(index):
                    if index in self._outcomes:
                        # Another worker's propagation already published the
                        # block for this probe; nothing left to do.
                        return
                    self._release_reservation_locked(index)
                    self._propagate_blocks_locked()
                    self._bump_locked()
                    return
                if index != self._cursor and index not in self._reserved \
                        and index not in self._outcomes:
                    def becomes_admittable(index=index):
                        # Reaching the delivery cursor exempts the probe from
                        # the reorder budget; a propagated block or a newly
                        # safe buffer position also ends the wait.
                        return (index == self._cursor
                                or index in self._outcomes
                                or self._is_safe_locked(index))
                    if not becomes_admittable():
                        self._wait_change_locked(becomes_admittable)
                        continue
                    if index == self._cursor or index in self._outcomes:
                        # Exempt cursor probe or a block published while
                        # waiting; loop back to the terminal/dep checks.
                        continue
                    self._reserved.add(index)
                    self._used += self._manifest[index][4]
                if self._inflight >= self._max_parallel:
                    self._wait_change_locked(
                        lambda index=index:
                            self._inflight < self._max_parallel
                            or index in self._outcomes)
                    # A block may have been published while waiting for a slot.
                    continue
                self._inflight += 1
                break

        # Phase 2: run the application without holding the scheduling lock so
        # other probes keep progressing while this source is slow.
        result = None
        try:
            result = _execute_probe(
                self._app, self._env_template, self._manifest[index]
            )
        finally:
            # Phase 3: publish and release the permit in one critical section.
            # The acquire/release pair is now strictly balanced.
            with self._cond:
                self._inflight -= 1
                if result is None:
                    # _execute_probe is designed never to raise; treat any
                    # escape as a terminal source failure rather than losing
                    # the probe and deadlocking delivery.
                    probe_id = self._manifest[index][0]
                    result = (probe_id, "source_error", None, b"")
                # The reservation turns into either a published body (counted
                # through _results while it waits for delivery) or nothing on
                # failure.  Either way the reservation itself is released.
                self._release_reservation_locked(index)
                self._publish_locked(index, result)
                self._propagate_blocks_locked()
                self._bump_locked()

    def _deps_terminal_locked(self, index):
        return all(dep in self._outcomes for dep in self._need_index[index])

    def _any_dep_failed_locked(self, index):
        return any(self._outcomes[dep] != "ok"
                   for dep in self._need_index[index])

    def _propagate_blocks_locked(self):
        changed = True
        while changed:
            changed = False
            for index in range(len(self._manifest)):
                if index in self._outcomes:
                    continue
                if not self._deps_terminal_locked(index):
                    continue
                if self._any_dep_failed_locked(index):
                    probe_id = self._manifest[index][0]
                    self._release_reservation_locked(index)
                    self._publish_locked(
                        index, (probe_id, "blocked", None, b""))
                    changed = True

    def _release_reservation_locked(self, index):
        if index in self._reserved:
            self._reserved.discard(index)
            self._used -= self._manifest[index][4]

    def _is_safe_locked(self, index):
        """Admit ``index`` only if every prefix stays deliverable.

        For every input prefix ``cut`` we account the bodies that would be
        held in the reorder buffer while that prefix is being delivered:
        reserved in-flight bodies, completed bodies behind the cursor, and
        the candidate's own body, restricted to probes positioned at or after
        ``cut``.  The static manifest check guarantees the still-outstanding
        mandatory probes of every prefix fit in whatever room remains.
        """
        size = self._manifest[index][4]

        def held_at_or_after(cut):
            total = size if index >= cut else 0
            for reserved in self._reserved:
                if reserved >= cut:
                    total += self._manifest[reserved][4]
            for done, result in self._results.items():
                # The probe at the delivery cursor owns its separate body
                # workspace and never charges the reorder budget.
                if done == self._cursor or result[1] != "ok":
                    continue
                if done >= cut:
                    total += self._manifest[done][4]
            return total

        # Global hard cap, including bodies that have not reached a prefix
        # boundary yet.
        if held_at_or_after(0) > self._reorder_bytes:
            return False
        for cut in range(self._cursor, len(self._manifest) + 1):
            held = held_at_or_after(cut)
            outstanding = 0
            for required in self._required_after[cut]:
                if (required in self._reserved or required in self._outcomes
                        or required == index):
                    continue
                outstanding += self._manifest[required][4]
            if held + outstanding > self._reorder_bytes:
                return False
        return True
