"""Unit tests for the process-local negative 404 cache.

These tests use a fake clock so TTL and eviction behaviour is deterministic
without sleeping; the HTTP/threading semantics are covered separately in
tests/test_negative_cache_api.py against two real servers.
"""
from __future__ import annotations

import threading

import pytest

from app.negative_cache import NegativeReleaseCache


class FakeClock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t

    def advance(self, dt):
        self.t += dt


@pytest.fixture()
def clock():
    return FakeClock()


@pytest.fixture()
def cache(clock):
    return NegativeReleaseCache(ttl_seconds=2.0, max_entries=3, clock=clock)


def test_miss_then_hit_within_ttl(cache):
    assert cache.get(7) is None
    assert cache.remember_404(7, epoch_at_lookup=0) is True
    expires_at = cache.get(7)
    assert expires_at is not None and expires_at > 1000.0
    assert cache.hits == 1 and cache.misses == 1


def test_entry_expires_after_ttl(cache, clock):
    cache.remember_404(7, 0)
    clock.advance(1.9)
    assert cache.get(7) is not None
    assert cache.hits == 1
    clock.advance(0.2)  # past the 2s TTL
    assert cache.get(7) is None
    assert len(cache) == 0
    # Expiry counts as a miss, forcing a fresh database read.
    assert cache.misses == 1


def test_epoch_advance_keeps_stored_entries_reusable_until_ttl(cache, clock):
    cache.remember_404(7, epoch_at_lookup=0)
    cache.bump_epoch()  # another serial got published
    # The entry stays physically present and is still served: serial 7 really
    # is absent, and the epoch only gates *new* admissions.
    assert len(cache) == 1
    assert cache.get(7) is not None
    clock.advance(2.1)  # ...until its own TTL runs out.
    assert cache.get(7) is None


def test_other_serial_publish_keeps_unrelated_verdict_reusable(cache):
    cache.remember_404(100, 0)
    cache.invalidate(101)
    cache.bump_epoch()  # serial 101 published
    # 100's cached 404 survives both the pop of another serial and the bump.
    assert cache.get(100) is not None
    cache.invalidate(102)
    cache.bump_epoch()  # yet another serial published
    assert cache.get(100) is not None


def test_remember_404_rejected_when_epoch_moved_during_lookup(cache):
    # The "late 404" guard: lookup started at epoch 0, a publish committed
    # before the verdict came back.  The stale 404 must not enter the cache.
    cache.bump_epoch()
    assert cache.remember_404(7, epoch_at_lookup=0) is False
    assert cache.get(7) is None
    # A verdict produced after the bump is admitted normally.
    assert cache.remember_404(7, epoch_at_lookup=cache.current_epoch()) is True
    assert cache.get(7) is not None


def test_invalidate_drops_one_serial(cache):
    cache.remember_404(7, 0)
    cache.remember_404(8, 0)
    cache.invalidate(7)
    assert len(cache) == 1
    assert cache.get(7) is None
    assert cache.get(8) is not None


def test_capacity_evicts_lru_first(cache):
    for serial in (1, 2, 3):
        assert cache.remember_404(serial, 0) is True
    assert len(cache) == 3
    # Touch serial 1 so serial 2 becomes the least recently used.
    assert cache.get(1) is not None
    assert cache.remember_404(4, 0) is True
    assert len(cache) == 3
    assert cache.get(2) is None       # evicted
    assert {s for s in (1, 3, 4) if cache.get(s) is not None} == {1, 3, 4}


def test_capacity_is_a_hard_limit_under_overwrite(cache):
    for serial in range(10):
        cache.remember_404(serial, 0)
    assert len(cache) <= 3


def test_concurrent_access_is_safe(cache):
    errors = []

    def worker(base):
        try:
            for i in range(500):
                serial = base + i
                cache.remember_404(serial, cache.current_epoch())
                cache.get(serial)
                if i % 7 == 0:
                    cache.bump_epoch()
                if i % 11 == 0:
                    cache.invalidate(serial)
        except Exception as exc:  # pragma: no cover - failure signal
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(b,)) for b in (0, 1000, 2000)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert len(cache) <= 3


def test_constructor_rejects_bad_arguments():
    with pytest.raises(ValueError):
        NegativeReleaseCache(ttl_seconds=0)
    with pytest.raises(ValueError):
        NegativeReleaseCache(max_entries=0)
