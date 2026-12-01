"""Process-local negative cache for ``GET /api/releases/{serial}`` 404s.

An operator waiting for a release to land polls the *same* not-yet-issued
serial over and over.  Every one of those requests currently performs a full
primary-key lookup against the ``releases`` table even though the answer can
only change when this process commits a new release.  This module remembers
"serial X was absent at time t" for a short while so that repeated lookups
within the window are answered without touching PostgreSQL at all.

Why this is safe in this deployment
------------------------------------
* **One process serves one site** (one uvicorn worker per container, see the
  Dockerfile); every write to the site's database goes through that process.
  The cache therefore sees every local commit and can invalidate itself.
  It deliberately does *not* try to be correct for multi-process or
  out-of-band writes -- the TTL bounds staleness, and such topologies are not
  used here.
* **A global monotonic epoch is bumped by every publish transaction after it
  commits.**  A 404 is only *admitted* into the cache when the epoch observed
  before its lookup still equals the current epoch (``remember_404``).  A
  lookup whose database read ran before a commit but whose response comes
  back after it holds a stale snapshot and is refused entry, so its late 404
  can never be served to a later request -- the next request reads the
  database and sees the committed release.
* **Publishing a different serial does not evict other entries.**  The epoch
  only gates *new admissions*; entries already stored for other serials are
  unaffected and stay reusable until their TTL expires (the serial really is
  still absent).  The one serial that was actually published is popped
  explicitly so it is resolved immediately.
* **Only negative answers are cached.**  Found rows are always served from
  the database, so there is no positive-result staleness problem.
* **Bounded memory and short TTL.**  The map is capped at ``max_entries``
  (least recently used serial evicted when full) and every entry expires
  after ``ttl`` seconds, so the cache cannot grow without limit or pin old
  answers.
* **Database errors are never cached and never translated** -- on a lookup
  failure the exception propagates to the existing error handler, which
  answers with the same 503 as before.

The class is thread-safe: uvicorn runs sync endpoints in a thread pool, so all
mutating operations are guarded by one lock that is never held across a
database call.
"""
from __future__ import annotations

import threading
import time
from collections import OrderedDict

DEFAULT_TTL_SECONDS = 2.0
DEFAULT_MAX_ENTRIES = 4096


class NegativeReleaseCache:
    """Bounded, short-lived cache of not-founded serials for one process."""

    def __init__(self, ttl_seconds: float = DEFAULT_TTL_SECONDS,
                 max_entries: int = DEFAULT_MAX_ENTRIES, *, clock=time.monotonic):
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        self.ttl = float(ttl_seconds)
        self.max_entries = int(max_entries)
        self._clock = clock
        self._lock = threading.Lock()
        # serial -> expiry timestamp (monotonic clock).
        self._entries: "OrderedDict[int, float]" = OrderedDict()
        # Bumped once per committed publish transaction.
        self._epoch = 0
        # Observability counters (also used by the self-tests).
        self.hits = 0
        self.misses = 0

    # -- epoch / invalidation ------------------------------------------------
    def current_epoch(self) -> int:
        with self._lock:
            return self._epoch

    def bump_epoch(self) -> None:
        """Note that a publish transaction just committed.

        Deliberately does not touch stored entries: it only moves the epoch
        against which *new* 404 admissions are checked, so unrelated serials'
        cached verdicts remain reusable.
        """
        with self._lock:
            self._epoch += 1

    def invalidate(self, serial: int) -> None:
        """Drop any cached 404 for one serial (the one just published)."""
        with self._lock:
            self._entries.pop(serial, None)

    # -- lookups -------------------------------------------------------------
    def get(self, serial: int):
        """Return the expiry timestamp for a valid entry, or ``None``.

        Only TTL expiry invalidates a stored entry; an epoch bump does not,
        because stale verdicts are refused at admission time rather than
        retroactively invalidated.
        """
        now = self._clock()
        with self._lock:
            expires_at = self._entries.get(serial)
            if expires_at is None:
                self.misses += 1
                return None
            if expires_at <= now:
                self._entries.pop(serial, None)
                self.misses += 1
                return None
            # Mark most-recently used for the LRU eviction policy.
            self._entries.move_to_end(serial)
            self.hits += 1
            return expires_at

    def remember_404(self, serial: int, epoch_at_lookup: int) -> bool:
        """Cache a 404 verdict produced while the epoch was ``epoch_at_lookup``.

        Returns ``True`` when the entry was stored, ``False`` when a publish
        committed in the meantime (the epoch moved): in that case caching the
        verdict would be wrong, so the caller leaves it uncached and the next
        request re-queries the database.
        """
        now = self._clock()
        with self._lock:
            if epoch_at_lookup != self._epoch:
                return False
            self._entries.pop(serial, None)
            self._entries[serial] = now + self.ttl
            if len(self._entries) > self.max_entries:
                # Drop expired entries first; if still over capacity, evict
                # the least recently used serials.
                for key in [k for k, exp in self._entries.items() if exp <= now]:
                    self._entries.pop(key, None)
                while len(self._entries) > self.max_entries:
                    self._entries.popitem(last=False)
            return True

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
