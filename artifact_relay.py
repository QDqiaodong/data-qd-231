"""Per-block verified relay for immutable artifact downloads.

An :class:`ArtifactRelay` is a WSGI application mounted on its own download
route and serves exactly one immutable artifact version.  The front end only
forwards plain GET requests (no request body, no query string, no Range or
conditional headers).  The artifact is split into at most 256 blocks; every
block is checked against the publisher's SHA-256 digest before it may leave
the relay, and the artifact's final block is held back until the mirror
response it came from has closed cleanly.

Mirrors are ordinary WSGI applications (a :class:`draining.RollingDrain`
works directly) that each serve one configured half-open block window
``[first, stop)`` from the window start.  For every mirror request the relay
copies the caller's environ, keeps ``drain.lane`` and sets
``environ["relay.window"] = (first, stop)``.  A mirror answers ``200`` with
one ``Content-Length`` covering its whole window and yields one ``bytes``
block at a time in block order; it never uses ``write()``.

Each client download budgets two quotas: mirror calls (``max_opens``,
consumed even by failed calls) and re-reads of block positions already
delivered to the client (``max_replay_blocks``, charged before the attempted
re-read; replayed blocks are verified again but never delivered twice).  A
same-length block that fails the digest check is content-corruption
evidence: the mirror is quarantined instance-wide and never called again.
Ordinary transport or protocol failures (non-200, wrong declared length,
early exhaustion, bad block type or length, exceptions from the app, its
iteration or its cleanup) only exclude the mirror for the remainder of that
download.  While any combination of admissible windows can still finish the
artifact within the remaining quotas the relay continues; otherwise it
answers ``503`` with body ``artifact unavailable`` before the first byte, or
raises :class:`TransferInterrupted` once output has started.
"""

import hashlib
from threading import Lock

MAX_BLOCK_BYTES = 4096
MAX_BLOCKS = 256
MAX_MIRRORS = 8
MAX_MIRROR_ID = 64
MAX_OPENS = 8
MAX_REPLAY_BLOCKS = 256

_UNAVAILABLE_BODY = b"artifact unavailable"
_INF = 1 << 30


class TransferInterrupted(Exception):
    """Output already started but no quota-compliant continuation remains."""


def _is_int(value, minimum, maximum):
    return (not isinstance(value, bool) and isinstance(value, int)
            and minimum <= value <= maximum)


def _status_code(status):
    try:
        return int(str(status).split(" ", 1)[0])
    except (ValueError, TypeError, IndexError):
        return None


class _Mirror:
    __slots__ = ("mirror_id", "first", "stop", "app")

    def __init__(self, mirror_id, first, stop, app):
        self.mirror_id = mirror_id
        self.first = first
        self.stop = stop
        self.app = app


class _CapturedStartResponse:
    """Capture the mirror's single status/headers submission."""

    __slots__ = ("status", "headers", "exc_info", "status_code")

    def __init__(self):
        self.status = None
        self.headers = None
        self.exc_info = None
        self.status_code = None

    def __call__(self, status, headers, exc_info=None):
        self.status = status
        self.headers = headers
        self.exc_info = exc_info
        self.status_code = _status_code(status)

        def unsupported_write(_data):
            raise RuntimeError("relay mirrors must return iterables, "
                               "not use write()")

        return unsupported_write


class _OnceClose:
    """Call an acquired mirror response's ``close`` at most once."""

    __slots__ = ("_close", "called")

    def __init__(self, response):
        close = getattr(response, "close", None)
        self._close = close if callable(close) else None
        self.called = False

    def close(self):
        if self.called:
            return
        # Mark before calling so a failing cleanup is never retried.
        self.called = True
        if self._close is not None:
            self._close()


class ArtifactRelay:
    """WSGI app relaying one digest-verified artifact from windowed mirrors."""

    def __init__(self, block_bytes, length, digests, mirrors,
                 max_opens, max_replay_blocks):
        if not _is_int(block_bytes, 1, MAX_BLOCK_BYTES):
            raise ValueError(
                "block_bytes must be an integer between 1 and %d"
                % MAX_BLOCK_BYTES
            )
        if not _is_int(length, 1, MAX_BLOCKS * block_bytes):
            raise ValueError(
                "length must be a positive integer spanning at most %d "
                "blocks" % MAX_BLOCKS
            )

        self.block_bytes = block_bytes
        self.length = length
        self._n_blocks = (length + block_bytes - 1) // block_bytes

        try:
            digest_items = list(digests)
        except TypeError as exc:
            raise ValueError(
                "digests must be an iterable of 32-byte digests"
            ) from exc
        if len(digest_items) != self._n_blocks:
            raise ValueError(
                "digests must contain exactly one digest per block"
            )
        checked_digests = []
        for item in digest_items:
            if not isinstance(item, (bytes, bytearray, memoryview)) \
                    or len(item) != 32:
                raise ValueError(
                    "each digest must be a raw 32-byte SHA-256 digest"
                )
            checked_digests.append(bytes(item))
        self.digests = tuple(checked_digests)

        try:
            mirror_items = list(mirrors)
        except TypeError as exc:
            raise ValueError(
                "mirrors must be an iterable of (id, first, stop, app)"
            ) from exc
        if not 1 <= len(mirror_items) <= MAX_MIRRORS:
            raise ValueError(
                "between 1 and %d mirrors are required" % MAX_MIRRORS
            )
        seen_ids = set()
        parsed = []
        for position, item in enumerate(mirror_items):
            if not isinstance(item, (tuple, list)) or len(item) != 4:
                raise ValueError(
                    "mirror at position %d must be (id, first, stop, app)"
                    % position
                )
            mirror_id, first, stop, app = item
            if not isinstance(mirror_id, str) \
                    or not 1 <= len(mirror_id) <= MAX_MIRROR_ID:
                raise ValueError(
                    "mirror id at position %d must be a string of 1 to %d "
                    "characters" % (position, MAX_MIRROR_ID)
                )
            if mirror_id in seen_ids:
                raise ValueError("duplicate mirror id: %r" % (mirror_id,))
            seen_ids.add(mirror_id)
            if not _is_int(first, 0, self._n_blocks - 1):
                raise ValueError(
                    "mirror %r window start must be a block number inside "
                    "the artifact" % (mirror_id,)
                )
            if not _is_int(stop, first + 1, self._n_blocks):
                raise ValueError(
                    "mirror %r window stop must be greater than its start "
                    "and inside the artifact" % (mirror_id,)
                )
            if not callable(app):
                raise ValueError("mirror %r app must be callable"
                                 % (mirror_id,))
            parsed.append(_Mirror(mirror_id, first, stop, app))
        self.mirrors = tuple(parsed)

        if not _is_int(max_opens, 1, MAX_OPENS):
            raise ValueError(
                "max_opens must be an integer between 1 and %d" % MAX_OPENS
            )
        if not _is_int(max_replay_blocks, 0, MAX_REPLAY_BLOCKS):
            raise ValueError(
                "max_replay_blocks must be an integer between 0 and %d"
                % MAX_REPLAY_BLOCKS
            )
        self.max_opens = max_opens
        self.max_replay_blocks = max_replay_blocks

        # Quarantine state lives only in this instance and never recovers.
        self._lock = Lock()
        self._quarantined = set()

    def __call__(self, environ, start_response):
        # Fully lazy: no mirror is called and no header is submitted until
        # the downstream server actually pulls the first block.
        return _RelayResponse(self, environ, start_response)

    # ------------------------------------------------------------------
    # Shared instance state
    # ------------------------------------------------------------------
    def _is_quarantined(self, index):
        with self._lock:
            return index in self._quarantined

    def _quarantine(self, index):
        with self._lock:
            self._quarantined.add(index)

    # ------------------------------------------------------------------
    # Artifact geometry
    # ------------------------------------------------------------------
    def _block_size(self, index):
        if index == self._n_blocks - 1:
            return self.length - (self._n_blocks - 1) * self.block_bytes
        return self.block_bytes

    def _byte_offset(self, index):
        if index >= self._n_blocks:
            return self.length
        return index * self.block_bytes


class _RelayResponse:
    """One pull-driven, quota-budgeted client download."""

    def __init__(self, relay, environ, start_response):
        self._relay = relay
        self._environ = environ
        self._start_response = start_response
        self._delivered = 0
        self._opens_left = relay.max_opens
        self._replays_left = relay.max_replay_blocks
        self._failed = set()
        self._opened_any = False
        self._started = False
        self._finished = False
        self._closed = False
        self._current = None
        self._current_index = None
        self._iterator = None
        self._mirror_pos = 0

    def __iter__(self):
        return self

    def __next__(self):
        if self._finished:
            raise StopIteration
        try:
            return self._pump()
        except BaseException:
            # Any escape (including TransferInterrupted) terminates the
            # body; an acquired mirror response is never leaked.
            self._finished = True
            self._release_current_quietly()
            raise

    def close(self):
        if self._closed:
            return
        self._closed = True
        self._finished = True
        # Never read or retry in order to close; just release what is held.
        self._release_current_quietly()

    # ------------------------------------------------------------------
    # Block pump
    # ------------------------------------------------------------------
    def _pump(self):
        relay = self._relay
        while True:
            if self._current is None:
                index = self._choose_mirror()
                if index is None:
                    if self._started:
                        raise TransferInterrupted(
                            "no quota-compliant window combination remains"
                        )
                    self._start_unavailable()
                    return _UNAVAILABLE_BODY
                self._open(index)
                continue

            mirror = relay.mirrors[self._current_index]
            if self._mirror_pos >= mirror.stop:
                # Window exhausted: finish the old response's cleanup before
                # any replacement mirror is called.
                self._close_current_window()
                continue

            position = self._mirror_pos
            replay = position < self._delivered
            if replay:
                # The re-read attempt itself consumes replay quota, so the
                # charge is taken before the block is fetched.
                if self._replays_left <= 0:
                    self._fail_current(quarantine=False)
                    continue
                self._replays_left -= 1
            try:
                block = next(self._iterator)
            except StopIteration:
                # The mirror ended before its window was served.
                self._fail_current(quarantine=False)
                continue
            except Exception:
                self._fail_current(quarantine=False)
                continue

            if not isinstance(block, bytes) \
                    or len(block) != relay._block_size(position):
                self._fail_current(quarantine=False)
                continue
            if hashlib.sha256(block).digest() != relay.digests[position]:
                # A same-length block contradicting the publisher digest is
                # content-corruption evidence against this mirror.
                self._fail_current(quarantine=True)
                continue
            self._mirror_pos += 1
            if replay:
                continue  # Verified again, but never delivered twice.

            if position == relay._n_blocks - 1:
                # The final block is delivered only after its mirror has
                # closed successfully; on close failure it was never
                # delivered, so another mirror may re-fetch it.
                if not self._close_current_for_tail():
                    continue
                self._delivered += 1
                self._ensure_started()
                self._finished = True
                return block

            self._delivered += 1
            self._ensure_started()
            return block

    def _start_unavailable(self):
        self._started = True
        self._finished = True
        self._start_response(
            "503 Service Unavailable",
            [("Content-Type", "text/plain"),
             ("Content-Length", str(len(_UNAVAILABLE_BODY)))],
        )

    def _ensure_started(self):
        if not self._started:
            self._started = True
            self._start_response(
                "200 OK",
                [("Content-Length", str(self._relay.length))],
            )

    # ------------------------------------------------------------------
    # Mirror selection
    # ------------------------------------------------------------------
    def _choose_mirror(self):
        relay = self._relay
        n_blocks = relay._n_blocks
        admissible = [
            index for index in range(len(relay.mirrors))
            if index not in self._failed and not relay._is_quarantined(index)
        ]

        # The first configured mirror keeps the download when it is
        # admissible and holds the whole artifact.
        if not self._opened_any:
            preferred = relay.mirrors[0]
            if 0 in admissible and preferred.first == 0 \
                    and preferred.stop == n_blocks:
                return 0

        memo = {}

        def min_replays(position, opens):
            """Minimum replay blocks needed to finish from ``position``."""
            if position >= n_blocks:
                return 0
            if opens <= 0:
                return _INF
            key = (position, opens)
            if key not in memo:
                best = _INF
                for index in admissible:
                    mirror = relay.mirrors[index]
                    if mirror.first <= position < mirror.stop:
                        cost = (position - mirror.first
                                + min_replays(mirror.stop, opens - 1))
                        if cost < best:
                            best = cost
                memo[key] = best
            return memo[key]

        if min_replays(self._delivered, self._opens_left) > self._replays_left:
            return None
        # Pick the first admissible window that reaches the current progress
        # and still leaves a quota-compliant completion, so the relay never
        # walks into a dead end while a feasible combination exists.
        for index in admissible:
            mirror = relay.mirrors[index]
            if mirror.first <= self._delivered < mirror.stop:
                cost = (self._delivered - mirror.first
                        + min_replays(mirror.stop, self._opens_left - 1))
                if cost <= self._replays_left:
                    return index
        return None

    # ------------------------------------------------------------------
    # Mirror calls
    # ------------------------------------------------------------------
    def _open(self, index):
        relay = self._relay
        mirror = relay.mirrors[index]
        if relay._is_quarantined(index) or index in self._failed:
            # Lost a race with a concurrent quarantine; no call is made and
            # no quota is consumed, so simply replan.
            return
        # Calling a mirror consumes open quota even when the call fails.
        self._opens_left -= 1
        self._opened_any = True
        environ = dict(self._environ)
        environ["relay.window"] = (mirror.first, mirror.stop)
        captured = _CapturedStartResponse()
        try:
            result = mirror.app(environ, captured)
        except Exception:
            self._failed.add(index)
            return
        closer = _OnceClose(result)
        try:
            self._check_window_headers(mirror, captured)
            iterator = iter(result)
        except Exception:
            try:
                closer.close()
            except Exception:
                pass
            self._failed.add(index)
            return
        self._current = closer
        self._current_index = index
        self._iterator = iterator
        self._mirror_pos = mirror.first

    def _check_window_headers(self, mirror, captured):
        if captured.status_code != 200:
            raise ValueError("mirror did not answer 200")
        values = []
        for name, value in captured.headers or ():
            if name.lower() == "content-length":
                values.append(value)
        if len(values) != 1:
            raise ValueError("mirror must declare exactly one Content-Length")
        try:
            declared = int(values[0])
        except (TypeError, ValueError):
            raise ValueError("mirror Content-Length is not a number") from None
        expected = (self._relay._byte_offset(mirror.stop)
                    - self._relay._byte_offset(mirror.first))
        if declared != expected:
            raise ValueError("mirror Content-Length does not cover its window")

    # ------------------------------------------------------------------
    # Current mirror cleanup (each acquired response is cleaned up once)
    # ------------------------------------------------------------------
    def _detach_current(self):
        closer = self._current
        self._current = None
        self._iterator = None
        return closer

    def _close_current_window(self):
        index = self._current_index
        closer = self._detach_current()
        try:
            closer.close()
        except Exception:
            self._failed.add(index)

    def _close_current_for_tail(self):
        index = self._current_index
        closer = self._detach_current()
        try:
            closer.close()
        except Exception:
            self._failed.add(index)
            return False
        return True

    def _fail_current(self, quarantine):
        index = self._current_index
        if quarantine:
            # Recorded before cleanup: a later close error cannot erase an
            # already observed digest mismatch.
            self._relay._quarantine(index)
        self._failed.add(index)
        closer = self._detach_current()
        if closer is not None:
            try:
                closer.close()
            except Exception:
                pass

    def _release_current_quietly(self):
        closer = self._detach_current()
        if closer is not None:
            try:
                closer.close()
            except Exception:
                pass
