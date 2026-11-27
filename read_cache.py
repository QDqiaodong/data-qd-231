"""Invalidatable conditional GET cache for marked public WSGI queries.

The middleware wraps any WSGI application (typically a
:class:`draining.RollingDrain` or an export spool around one).  A trusted
front end marks cacheable requests with ``environ["readcache.key"]``; every
origin fetch still goes through the wrapped application, the cache never
selects a worker itself.

Representations are only reused while fresh, revalidated with a conditional
origin request afterwards, and ``purge(key)`` makes every request that has not
committed a downstream representation abandon pre-invalidation state -- even
when the origin response that would confirm it is already on its way back.
"""

import re
from threading import RLock

_MIB = 1024 * 1024
MAX_BYTE_BUDGET = 16 * _MIB
MAX_BODY = 64 * 1024
MAX_MANAGED_REQUESTS = 64
MAX_KEY_LENGTH = 128
_MIN_TTL = 1
_MAX_TTL = 3600

_ETAG_RE = re.compile(r'"[A-Za-z0-9_-]{1,64}"\Z')
_INVALIDATED_BODY = b"cache invalidated"


def _status_code(status):
    try:
        return int(str(status).split(" ", 1)[0])
    except (ValueError, TypeError, IndexError):
        return None


def _header_values(headers, name):
    wanted = name.lower()
    values = []
    for header_name, value in headers:
        if header_name.lower() == wanted:
            values.append(value)
    return values


def _single_etag(headers):
    values = _header_values(headers, "etag")
    if len(values) != 1:
        raise ValueError("source response must carry exactly one ETag")
    value = values[0]
    match = _ETAG_RE.fullmatch(value)
    if match is None:
        raise ValueError("source ETag is not a valid strong validator")
    return match.group(0)[1:-1]


class _KeyState:
    """Per-key epoch and live entry; removed once no request or entry uses it."""

    __slots__ = ("entry", "epoch", "refs")

    def __init__(self):
        self.entry = None
        self.epoch = 0
        self.refs = 0


class _Entry:
    __slots__ = (
        "state", "etag", "status", "headers", "body", "size",
        "expires_at", "pledges", "indexed", "counted", "seq",
    )

    def __init__(self, state, etag, status, headers, body, expires_at,
                 counted, seq):
        self.state = state
        self.etag = etag
        self.status = status
        self.headers = headers
        self.body = body
        self.size = len(body)
        self.expires_at = expires_at
        # Requests currently relying on this body (a revalidation in flight
        # or a response being delivered), independent of cache ownership.
        self.pledges = 0
        self.indexed = False
        # Counted entries charge the shared byte budget until their last
        # pledge drops after they leave the index.
        self.counted = counted
        self.seq = seq

    def is_live(self):
        """An entry survives while indexed or still pledged to a request."""
        return self.indexed or self.pledges > 0


class _Ticket:
    """Releases one request's state/entry references exactly once."""

    __slots__ = ("cache", "key", "state", "entry", "closed")

    def __init__(self, cache, key, state):
        self.cache = cache
        self.key = key
        self.state = state
        self.entry = None
        self.closed = False

    def release_entry(self):
        if self.entry is not None:
            self.cache._drop_entry_ref(self.entry)
            self.entry = None

    def release_all(self):
        if self.closed:
            return
        self.closed = True
        self.release_entry()
        self.cache._leave(self.key, self.state)


class _EntryResponse:
    """Serves one stored body and returns the pledge when finished."""

    __slots__ = ("_ticket", "_sent", "_finished")

    def __init__(self, ticket):
        self._ticket = ticket
        self._sent = False
        self._finished = False

    def __iter__(self):
        return self

    def __next__(self):
        if self._finished:
            raise StopIteration()
        if self._sent:
            self.close()
            raise StopIteration()
        self._sent = True
        return self._ticket.entry.body

    def close(self):
        ticket = self._ticket
        if ticket is not None and not ticket.closed:
            self._ticket = None
            ticket.release_all()


class _PassthroughResponse:
    """Replays an untouched origin response and closes it once."""

    __slots__ = ("_result", "_closer", "_ticket", "_finished", "_iterator")

    def __init__(self, result, closer, ticket):
        self._result = result
        self._closer = closer
        self._ticket = ticket
        self._finished = False
        self._iterator = None

    def __iter__(self):
        return self

    def __next__(self):
        if self._finished:
            raise StopIteration()
        try:
            if self._iterator is None:
                self._iterator = iter(self._result)
            return next(self._iterator)
        except BaseException:
            self.close()
            raise

    def close(self):
        if self._finished:
            return
        self._finished = True
        try:
            self._closer.close()
        finally:
            self._ticket.release_all()


class _OnceClose:
    __slots__ = ("_close", "called")

    def __init__(self, response):
        close = getattr(response, "close", None)
        self._close = close if callable(close) else None
        self.called = False

    def close(self):
        if self.called:
            return
        self.called = True
        if self._close is not None:
            self._close()


class _CapturedStartResponse:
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
            raise RuntimeError("read cache origins must return iterables, "
                               "not use write()")

        return unsupported_write


class _Source200:
    __slots__ = ("etag", "status", "headers", "body")

    def __init__(self, etag, status, headers, body):
        self.etag = etag
        self.status = status
        self.headers = headers
        self.body = body


class _Source304:
    __slots__ = ("etag",)

    def __init__(self, etag):
        self.etag = etag


class _SourceOther:
    __slots__ = ("captured", "result", "closer")

    def __init__(self, captured, result, closer):
        self.captured = captured
        self.result = result
        self.closer = closer


class ReadCache:
    """Budget-bounded, purge-aware conditional cache for marked GETs."""

    def __init__(self, app, byte_budget, ttl, clock):
        if not callable(app):
            raise ValueError("app must be callable")
        if isinstance(byte_budget, bool) or not isinstance(byte_budget, int):
            raise ValueError("byte_budget must be an integer")
        if not 0 <= byte_budget <= MAX_BYTE_BUDGET:
            raise ValueError("byte_budget must be between 0 and 16 MiB")
        if isinstance(ttl, bool) or not isinstance(ttl, int):
            raise ValueError("ttl must be an integer")
        if not _MIN_TTL <= ttl <= _MAX_TTL:
            raise ValueError("ttl must be between 1 and 3600 seconds")
        if not callable(clock):
            raise ValueError("clock must be callable")

        self.app = app
        self.byte_budget = byte_budget
        self.ttl = ttl
        self._clock = clock
        self._lock = RLock()
        self._states = {}
        self._used = 0
        self._managed = 0
        self._seq = 0

    # ------------------------------------------------------------------
    # Operations entry point
    # ------------------------------------------------------------------

    def purge(self, key):
        """Invalidate a key without waiting for any in-flight origin call."""
        with self._lock:
            state = self._states.get(key)
            if state is None:
                return
            state.epoch += 1
            entry = state.entry
            if entry is not None:
                state.entry = None
                entry.indexed = False
                # The body stays chargeable while pledged requests reference
                # it; an idle body is reclaimed immediately.
                self._reap_locked(entry)
            # With no in-flight request and no live entry there is nothing to
            # revalidate later, so drop the state rather than keep a tombstone.
            if state.refs == 0 and state.entry is None:
                del self._states[key]

    def __call__(self, environ, start_response):
        classified = self._classify(environ)
        if classified is None:
            return self.app(environ, start_response)

        key, client_etag = classified
        with self._lock:
            if self._managed >= MAX_MANAGED_REQUESTS:
                # Never block on cache capacity: treat overflow as unmanaged.
                overflow = True
            else:
                overflow = False
                self._managed += 1
                state = self._states.get(key)
                if state is None:
                    state = _KeyState()
                    self._states[key] = state
                state.refs += 1

        if overflow:
            return self.app(environ, start_response)

        ticket = _Ticket(self, key, state)
        try:
            return self._serve(environ, start_response, state, client_etag,
                               ticket)
        except BaseException:
            ticket.release_all()
            raise

    # ------------------------------------------------------------------
    # Request classification
    # ------------------------------------------------------------------

    def _classify(self, environ):
        if environ.get("REQUEST_METHOD") != "GET":
            return None
        # Range requests and marked exports always bypass the cache.
        if "HTTP_RANGE" in environ or "export.length" in environ:
            return None
        key = environ.get("readcache.key")
        if not isinstance(key, str) or not 1 <= len(key) <= MAX_KEY_LENGTH:
            return None
        raw = environ.get("HTTP_IF_NONE_MATCH")
        if raw is None:
            return key, None
        if not isinstance(raw, str):
            return None
        match = _ETAG_RE.fullmatch(raw)
        if match is None:
            return None
        return key, match.group(0)[1:-1]

    # ------------------------------------------------------------------
    # Main state machine
    # ------------------------------------------------------------------

    def _serve(self, environ, start_response, state, client_etag, ticket):
        source_calls = 0
        while True:
            with self._lock:
                epoch = state.epoch
                entry = state.entry
                now = self._clock()
                if entry is not None and now < entry.expires_at:
                    entry.pledges += 1
                    ticket.entry = entry
                    plan = "fresh"
                    conditional_etag = None
                elif entry is not None:
                    # The body stays pledged to this request while the origin
                    # confirmation is in flight.
                    entry.pledges += 1
                    ticket.entry = entry
                    plan = "conditional"
                    conditional_etag = entry.etag
                else:
                    plan = "unconditional"
                    conditional_etag = None

            if plan == "fresh":
                with self._lock:
                    still_usable = (
                        state.epoch == epoch
                        and state.entry is ticket.entry
                    )
                if still_usable:
                    return self._deliver(ticket, client_etag, start_response)
                # A purge or replacement happened between snapshot and
                # commitment; retry without spending an origin call.
                ticket.release_entry()
                continue

            source_calls += 1
            outcome = self._call_source(environ, conditional_etag)

            if isinstance(outcome, _SourceOther):
                # Other statuses are delivered verbatim and never confirm
                # freshness, so an invalidation boundary is irrelevant.
                return self._deliver_other(ticket, outcome, start_response)

            with self._lock:
                invalidated = state.epoch != epoch

            if isinstance(outcome, _Source304):
                if invalidated:
                    ticket.release_entry()
                    if source_calls >= 2:
                        return self._invalidated(ticket, start_response)
                    continue
                with self._lock:
                    usable = (
                        state.epoch == epoch
                        and state.entry is ticket.entry
                        and outcome.etag == ticket.entry.etag
                    )
                    if usable:
                        ticket.entry.expires_at = self._clock() + self.ttl
                if not usable:
                    # The 304 has no live matching body behind it any more.
                    ticket.release_entry()
                    if source_calls >= 2:
                        return self._invalidated(ticket, start_response)
                    continue
                return self._deliver(ticket, client_etag, start_response)

            # A source 200.  One that crossed a purge boundary cannot confirm
            # this request or repopulate the key.
            admitted = self._admit(state, epoch, outcome, ticket.entry)
            if admitted is None:
                # The key was invalidated while the source call was in flight.
                ticket.release_entry()
                if source_calls >= 2:
                    return self._invalidated(ticket, start_response)
                continue
            ticket.entry = admitted
            return self._deliver(ticket, client_etag, start_response)

    # ------------------------------------------------------------------
    # Origin calls
    # ------------------------------------------------------------------

    def _call_source(self, environ, etag):
        # Never mutate the caller's environ; the client validator is never
        # forwarded as evidence of a locally held body.
        source_environ = dict(environ)
        if etag is None:
            source_environ.pop("HTTP_IF_NONE_MATCH", None)
        else:
            source_environ["HTTP_IF_NONE_MATCH"] = '"%s"' % etag

        captured = _CapturedStartResponse()
        result = self.app(source_environ, captured)
        closer = _OnceClose(result)
        try:
            code = captured.status_code
            if code is None:
                raise ValueError("origin did not start a response")
            if code == 304:
                self._require_empty_body(result)
                response_etag = _single_etag(captured.headers)
                if etag is None:
                    raise ValueError(
                        "unconditional origin request returned 304"
                    )
                if response_etag != etag:
                    raise ValueError(
                        "origin 304 ETag does not match the condition"
                    )
                closer.close()
                return _Source304(response_etag)
            if code == 200:
                etag_value, status, headers, body = self._read_success(
                    result, captured
                )
                closer.close()
                return _Source200(etag_value, status, headers, body)
            return _SourceOther(captured, result, closer)
        except BaseException:
            closer.close()
            raise

    @staticmethod
    def _require_empty_body(result):
        for chunk in result:
            if chunk:
                raise ValueError("origin 304 response must have no body")

    def _read_success(self, result, captured):
        # The per-request read workset never grows past the 64 KiB body cap:
        # accumulation stops at the boundary before joining another chunk.
        chunks = []
        total = 0
        for chunk in result:
            if total + len(chunk) > MAX_BODY:
                raise ValueError("origin body exceeds 64 KiB")
            total += len(chunk)
            chunks.append(chunk)
        body = b"".join(chunks)

        length_values = _header_values(captured.headers, "content-length")
        if len(length_values) != 1:
            raise ValueError(
                "origin 200 must carry exactly one Content-Length"
            )
        try:
            content_length = int(length_values[0])
        except (TypeError, ValueError):
            raise ValueError("invalid origin Content-Length") from None
        if not 1 <= content_length <= MAX_BODY:
            raise ValueError("origin Content-Length is outside 1..65536")
        if content_length != len(body):
            raise ValueError(
                "origin body length does not match Content-Length"
            )
        etag_value = _single_etag(captured.headers)
        return etag_value, captured.status, list(captured.headers), body

    # ------------------------------------------------------------------
    # Cache admission and eviction
    # ------------------------------------------------------------------

    def _admit(self, state, epoch, outcome, old):
        with self._lock:
            if state.epoch != epoch:
                return None
            current = state.entry

            if current is not None and current.etag == outcome.etag:
                # Unchanged representation: reconfirm the existing entry and
                # drop the duplicate body.  This request's pledge transfers
                # onto the existing entry.
                if current is not old:
                    current.pledges += 1
                current.expires_at = self._clock() + self.ttl
                if old is not None and old is not current:
                    self._drop_pledge_locked(old)
                return current

            if current is not None:
                current.indexed = False
                state.entry = None
                if current is old:
                    # This request's pledge is consumed by the replacement.
                    current.pledges -= 1
                    old = None
                self._reap_locked(current)

            size = len(outcome.body)
            if size <= self.byte_budget:
                self._evict_until_fits(size)
            if size <= self.byte_budget and self._used + size <= self.byte_budget:
                self._seq += 1
                entry = _Entry(
                    state, outcome.etag, outcome.status,
                    list(outcome.headers), outcome.body,
                    self._clock() + self.ttl, True, self._seq,
                )
                entry.pledges = 1
                entry.indexed = True
                state.entry = entry
                self._used += size
            else:
                # Too large or budget occupied by pledged representations:
                # deliver normally without retaining a shared copy.
                entry = _Entry(
                    state, outcome.etag, outcome.status,
                    list(outcome.headers), outcome.body,
                    self._clock() + self.ttl, False, -1,
                )
                entry.pledges = 1

            if old is not None and old is not entry:
                self._drop_pledge_locked(old)
            return entry

    def _reap_locked(self, entry):
        """Release the budget of an entry that has left the index and is idle."""
        if not entry.indexed and entry.pledges == 0 and entry.counted:
            self._used -= entry.size
            entry.counted = False
            entry.body = None

    def _evict_until_fits(self, size):
        while self._used + size > self.byte_budget:
            victim = None
            for state in self._states.values():
                entry = state.entry
                if entry is None or entry.pledges != 0:
                    continue
                if victim is None or entry.seq < victim.seq:
                    victim = entry
            if victim is None:
                return
            victim.state.entry = None
            victim.indexed = False
            self._reap_locked(victim)

    # ------------------------------------------------------------------
    # Downstream delivery
    # ------------------------------------------------------------------

    def _deliver(self, ticket, client_etag, start_response):
        entry = ticket.entry
        if client_etag is not None and client_etag == entry.etag:
            start_response(
                "304 Not Modified",
                [("ETag", '"%s"' % entry.etag)],
            )
            ticket.release_all()
            return []
        start_response(entry.status, list(entry.headers))
        response = _EntryResponse(ticket)
        return response

    def _deliver_other(self, ticket, outcome, start_response):
        captured = outcome.captured
        start_response(captured.status, captured.headers, captured.exc_info)
        return _PassthroughResponse(
            outcome.result, outcome.closer, ticket
        )

    def _invalidated(self, ticket, start_response):
        start_response(
            "503 Service Unavailable",
            [
                ("Content-Type", "text/plain"),
                ("Content-Length", str(len(_INVALIDATED_BODY))),
            ],
        )
        ticket.release_all()
        return [_INVALIDATED_BODY]

    # ------------------------------------------------------------------
    # Reference bookkeeping
    # ------------------------------------------------------------------

    def _drop_entry_ref(self, entry):
        with self._lock:
            self._drop_pledge_locked(entry)

    def _drop_pledge_locked(self, entry):
        entry.pledges -= 1
        if entry.pledges < 0:
            raise AssertionError("read cache pledge underflow")
        self._reap_locked(entry)

    def _leave(self, key, state):
        with self._lock:
            self._managed -= 1
            state.refs -= 1
            entry = state.entry
            entry_dead = entry is None or not entry.is_live()
            if (
                state.refs == 0
                and entry_dead
                and self._states.get(key) is state
            ):
                if entry is not None:
                    state.entry = None
                del self._states[key]
