"""Per-address limit on failed authentication. A caller that keeps presenting bad tokens gets 429 with Retry-After
until its recent failures age out of the window, so guessing tokens against the daemon is slow.

Only failures are counted. A correct token is never refused here, and an address with no failures is never delayed.
DGXQ_AUTH_FAIL_LIMIT (default 20) failures are allowed in any DGXQ_AUTH_FAIL_WINDOW_S (default 60) seconds.
"""

from __future__ import annotations

import collections
import os
import threading
import time

_MAX_TRACKED = 4096  # addresses kept at once; the oldest quiet ones are dropped first


def _env(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


class FailureWindow:
    def __init__(self, limit: int | None = None, window_s: float | None = None, clock=time.monotonic):
        self.limit = int(_env("DGXQ_AUTH_FAIL_LIMIT", 20) if limit is None else limit)
        self.window_s = _env("DGXQ_AUTH_FAIL_WINDOW_S", 60.0) if window_s is None else float(window_s)
        self.clock = clock
        self._hits: "collections.OrderedDict[str, collections.deque]" = collections.OrderedDict()
        self._lock = threading.Lock()

    def _recent(self, key: str, now: float) -> collections.deque | None:
        hits = self._hits.get(key)
        if hits is None:
            return None
        while hits and now - hits[0] >= self.window_s:
            hits.popleft()
        if not hits:
            del self._hits[key]
            return None
        return hits

    def blocked(self, key: str) -> float:
        """Seconds to wait before this address may fail again, or 0 when it may try."""
        if self.limit <= 0:
            return 0.0
        now = self.clock()
        with self._lock:
            hits = self._recent(key, now)
            if hits is None or len(hits) < self.limit:
                return 0.0
            return max(1.0, self.window_s - (now - hits[0]))

    def record(self, key: str) -> None:
        """Count one failed authentication from this address."""
        if self.limit <= 0:
            return
        now = self.clock()
        with self._lock:
            hits = self._recent(key, now) or collections.deque()
            hits.append(now)
            self._hits[key] = hits
            self._hits.move_to_end(key)
            while len(self._hits) > _MAX_TRACKED:
                self._hits.popitem(last=False)
