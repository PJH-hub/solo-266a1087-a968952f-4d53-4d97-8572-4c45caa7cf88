"""In-process Redis stand-in for the local simulation.

Implements the list commands the dispatch service uses (LPUSH/BRPOP/RPOP with
count/RPUSH/LLEN/PING/pipeline) plus a `kill()` hook that simulates the old
queue container being stopped: every subsequent operation raises RedisError.
`reset_all()` restores every registered instance for the next scenario.
"""

import threading
import time


class RedisError(Exception):
    pass


_registry = {}
_registry_lock = threading.Lock()


class Pipeline:
    """Minimal redis-py pipeline: record calls, replay them on execute()."""

    def __init__(self, client):
        self._client = client
        self._ops = []

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)

        def op(*args, **kwargs):
            self._ops.append((name, args, kwargs))
            return self

        return op

    def execute(self):
        out = []
        for name, args, kwargs in self._ops:
            out.append(getattr(self._client, name)(*args, **kwargs))
        self._ops.clear()
        return out


class Redis:
    def __init__(self, url, **kwargs):
        self.url = url
        self._data = []
        self._cond = threading.Condition()
        self._down = False

    @classmethod
    def from_url(cls, url, **kwargs):
        inst = cls(url, **kwargs)
        with _registry_lock:
            _registry[url] = inst
        return inst

    def _check(self):
        if self._down:
            raise RedisError("connection refused (queue container stopped)")

    def pipeline(self, transaction=False):
        return Pipeline(self)

    def rpush(self, key, *values):
        with self._cond:
            self._check()
            self._data.extend(values)
            self._cond.notify_all()

    def lpush(self, key, *values):
        with self._cond:
            self._check()
            for v in reversed(values):
                self._data.insert(0, v)
            self._cond.notify_all()
        return len(self._data)

    def rpop(self, key, count=None):
        with self._cond:
            self._check()
            if not self._data:
                return None
            if count is None:
                return self._data.pop()
            taken = []
            for _ in range(min(int(count), len(self._data))):
                taken.append(self._data.pop())
            return taken

    def lpop(self, key):
        with self._cond:
            self._check()
            return self._data.pop(0) if self._data else None

    def brpop(self, key, timeout=0):
        with self._cond:
            self._check()
            deadline = time.monotonic() + (timeout or 0)
            while not self._data:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._cond.wait(min(remaining, 0.5))
                self._check()
            return (key, self._data.pop())

    def llen(self, key):
        with self._cond:
            self._check()
            return len(self._data)

    def ping(self):
        self._check()
        return True

    def reset(self):
        with self._cond:
            self._data.clear()
            self._down = False
            self._cond.notify_all()


def kill(url):
    """Simulate `docker stop` of a queue container."""
    with _registry_lock:
        inst = _registry[url]
    with inst._cond:
        inst._down = True
        inst._cond.notify_all()


def reset_all():
    with _registry_lock:
        for inst in _registry.values():
            inst.reset()
