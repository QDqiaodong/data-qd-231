"""One-way graceful drain for a threaded WSGI worker."""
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
        return self

    def __next__(self):
        if self.finish is None:
            raise StopIteration
        try:
            if self.iterator is None:
                self.iterator = iter(self.body)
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
