"""Budget-bounded spooling for marked WSGI file exports.

The middleware is intended to run outside :class:`draining.RollingDrain`.
A marked ``200`` response can be read to a local temporary file while the
source response (and therefore its worker slot) is closed.  Clients then
download from that file.  When the complete declared length cannot be reserved
up front, the original WSGI response is streamed directly instead.
"""

import os
import tempfile
from threading import Lock


_MIB = 1024 * 1024
MAX_EXPORT_LENGTH = 64 * _MIB
MAX_SPOOL_BUDGET = 256 * _MIB
_READ_CHUNK = 64 * 1024


def _valid_export_length(environ):
    """Return the trusted export length, None when unmarked, or raise."""
    if "export.length" not in environ:
        return None

    length = environ["export.length"]
    if isinstance(length, bool) or not isinstance(length, int):
        raise ValueError("export.length must be an integer")
    if not 1 <= length <= MAX_EXPORT_LENGTH:
        raise ValueError("export.length is outside the supported range")
    return length


def _status_code(status):
    try:
        return int(str(status).split(" ", 1)[0])
    except (ValueError, TypeError, IndexError):
        return None


class _BudgetGrant:
    __slots__ = ("_budget", "amount", "_released")

    def __init__(self, budget, amount):
        self._budget = budget
        self.amount = amount
        self._released = False

    def release(self):
        budget = self._budget
        with budget.lock:
            if self._released:
                return
            self._released = True
            budget.used -= self.amount


class _Budget:
    """Non-blocking byte budget shared by all responses of one middleware."""

    def __init__(self, limit):
        self.limit = limit
        self.used = 0
        self.lock = Lock()

    def reserve(self, amount):
        with self.lock:
            if amount > self.limit - self.used:
                return None
            self.used += amount
            return _BudgetGrant(self, amount)


class _OnceClose:
    """Call an underlying response's ``close`` at most once from this owner."""

    __slots__ = ("_close", "called")

    def __init__(self, response):
        close = getattr(response, "close", None)
        self._close = close if callable(close) else None
        self.called = False

    def close(self):
        if self.called:
            return
        # Mark before calling so a failing cleanup is never invoked twice by
        # this owner's failure path.
        self.called = True
        if self._close is not None:
            self._close()


class _CapturedStartResponse:
    """Capture a marked response's status and headers.

    Non-200 responses are started on the real WSGI ``start_response``
    immediately so their ``write()`` callable keeps its usual semantics.
    Successful export responses are held back until spooling and source cleanup
    have completed.
    """

    def __init__(self, start_response):
        self._outer = start_response
        self.status = None
        self.headers = None
        self.exc_info = None
        self.status_code = None
        self.outer_write = None

    def __call__(self, status, headers, exc_info=None):
        self.status = status
        self.headers = headers
        self.exc_info = exc_info
        self.status_code = _status_code(status)

        if self.status_code != 200:
            self.outer_write = self._outer(status, headers, exc_info)
            return self.outer_write

        # Marked 200 export applications are specified to iterate byte chunks
        # rather than use WSGI write().  Return a deliberate error if an
        # application violates that contract instead of silently losing data.
        def unsupported_write(_data):
            raise RuntimeError("write() is not supported for spooled exports")

        return unsupported_write

    def start_outer(self):
        self.outer_write = self._outer(
            self.status, self.headers, self.exc_info
        )
        return self.outer_write


class _SpoolFile:
    __slots__ = ("file", "name", "discarded")

    def __init__(self, fileobj):
        self.file = fileobj
        self.name = fileobj.name
        self.discarded = False

    @classmethod
    def create(cls, directory):
        # delete=True makes close() remove the directory entry.  The file stays
        # visible while an active spooled download owns it, which also lets
        # operators account for staging-directory usage.
        fileobj = tempfile.NamedTemporaryFile(
            mode="wb+",
            buffering=0,
            prefix="export-spool-",
            dir=os.fspath(directory),
            delete=True,
        )
        return cls(fileobj)

    def write_all(self, data):
        view = memoryview(data)
        try:
            while view:
                written = self.file.write(view)
                if not isinstance(written, int) or written <= 0:
                    raise OSError("short write to export spool file")
                view = view[written:]
        finally:
            view.release()

    def rewind(self):
        self.file.seek(0, os.SEEK_SET)

    def read_chunk(self):
        return os.read(self.file.fileno(), _READ_CHUNK)

    def discard(self):
        if self.discarded:
            return
        self.discarded = True
        self.file.close()


class _SpooledResponse:
    """WSGI iterable served entirely from a completed local spool file."""

    __slots__ = ("spool", "grant", "_finished")

    def __init__(self, spool, grant):
        self.spool = spool
        self.grant = grant
        self._finished = False

    def __iter__(self):
        return self

    def __next__(self):
        if self._finished:
            raise StopIteration()

        try:
            data = self.spool.read_chunk()
        except BaseException:
            self.close()
            raise

        if not data:
            # Reaching the extra read after the final chunk is true WSGI
            # exhaustion.  Return the budget only now, not while the server
            # still owns the final yielded chunk.
            self.close()
            raise StopIteration()

        return data

    def close(self):
        if self._finished:
            return
        self._finished = True
        try:
            self.spool.discard()
        finally:
            self.grant.release()


class _DirectResponse:
    """WSGI wrapper that keeps one source iterator and closes it once."""

    __slots__ = (
        "result", "_source", "_iterator", "_prefetched", "_prefetched_index",
        "_prefix_spool", "_prefix_grant", "_finished",
    )

    def __init__(self, result, source=None, prefetched=None,
                 prefix_spool=None, prefix_grant=None):
        self.result = result
        self._source = source if source is not None else _OnceClose(result)
        self._iterator = None
        # Bytes already removed from the source before a downgrade must still be
        # delivered exactly once and in order.
        self._prefetched = list(prefetched or ())
        self._prefetched_index = 0
        self._prefix_spool = prefix_spool
        self._prefix_grant = prefix_grant
        self._finished = False

    def __iter__(self):
        return self

    def __next__(self):
        if self._finished:
            raise StopIteration()

        if self._prefetched_index < len(self._prefetched):
            chunk = self._prefetched[self._prefetched_index]
            self._prefetched_index += 1
            return chunk

        try:
            if self._iterator is None:
                self._iterator = iter(self.result)
            return next(self._iterator)
        except StopIteration:
            # Exhaustion is a terminal source event; release the slot before
            # the WSGI server's later idempotent close() call.
            self.close()
            raise
        except BaseException:
            self.close()
            raise

    def close(self):
        if self._finished:
            return
        self._finished = True
        try:
            self._source.close()
        finally:
            try:
                if self._prefix_spool is not None:
                    self._prefix_spool.discard()
            finally:
                if self._prefix_grant is not None:
                    self._prefix_grant.release()


class ExportSpool:
    """Spool complete marked 200 exports when the byte budget can reserve them."""

    def __init__(self, app, directory, byte_budget):
        if isinstance(byte_budget, bool) or not isinstance(byte_budget, int):
            raise ValueError("byte_budget must be an integer")
        if not 0 <= byte_budget <= MAX_SPOOL_BUDGET:
            raise ValueError(
                "byte_budget must be between 0 and 256 MiB inclusive"
            )

        self.app = app
        # Preserve the caller's value; _SpoolFile converts it when creating a
        # temporary file.  os.fspath here still rejects clearly invalid types.
        os.fspath(directory)
        self.directory = directory
        self.byte_budget = byte_budget
        self._budget = _Budget(byte_budget)

    def __call__(self, environ, start_response):
        length = _valid_export_length(environ)
        if length is None:
            return self.app(environ, start_response)

        captured = _CapturedStartResponse(start_response)
        result = self.app(environ, captured)

        # Non-200 responses have already been started on the real
        # start_response by the capture shim.  Return them untouched.
        if captured.status_code != 200:
            return result

        source = _OnceClose(result)
        grant = None
        spool = None
        response = None

        try:
            self._validate_content_length(captured.headers, length)

            # A full declaration-sized promise is allowed by the budget
            # contract.  Failure is immediate and non-blocking: the original
            # response is streamed without reading ahead here.
            grant = self._budget.reserve(length)
            if grant is None:
                captured.start_outer()
                response = _DirectResponse(result, source)
                return response

            spool = _SpoolFile.create(self.directory)
            total = self._spool_source(result, spool, length)

            if total != length:
                raise ValueError(
                    "export body length %d does not match export.length %d"
                    % (total, length)
                )

            # Source exhaustion/cleanup must be finished before success headers
            # are submitted to the outer WSGI server.
            source.close()

            spool.rewind()
            captured.start_outer()
            response = _SpooledResponse(spool, grant)
            return response
        finally:
            if response is None:
                try:
                    if spool is not None:
                        spool.discard()
                finally:
                    try:
                        if grant is not None:
                            grant.release()
                    finally:
                        source.close()

    @staticmethod
    def _validate_content_length(headers, length):
        values = []
        if headers is not None:
            for name, value in headers:
                try:
                    if name.lower() == "content-length":
                        values.append(value)
                except AttributeError:
                    continue

        if len(values) != 1:
            raise ValueError("export must have exactly one Content-Length")

        value = values[0]
        if isinstance(value, bool):
            raise ValueError("invalid export Content-Length")
        try:
            header_length = int(value)
        except (TypeError, ValueError):
            raise ValueError("invalid export Content-Length") from None

        if header_length != length:
            raise ValueError("export Content-Length does not match export.length")

    @staticmethod
    def _spool_source(result, spool, length):
        iterator = iter(result)
        total = 0

        while True:
            try:
                chunk = next(iterator)
            except StopIteration:
                return total

            chunk_length = len(chunk)
            if total + chunk_length > length:
                # Do not write bytes beyond the declared export length.  The
                # failure path closes the source and removes the spool.
                raise ValueError("export body is longer than export.length")

            # memoryview accepts bytes and bytearray while rejecting text with
            # the TypeError required by WSGI byte chunks.
            spool.write_all(chunk)
            total += chunk_length
            # Do not retain the previous application chunk while waiting for
            # the source's next chunk.
            del chunk
