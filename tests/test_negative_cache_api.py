"""End-to-end tests for the new-site GET /api/releases/{serial} negative cache.

Runs on the same two-real-PostgreSQL / two-real-uvicorn harness as the rest
of the suite.  The requirements covered here:

* 10 polls of one unissued serial within 1s read the releases table at most
  once (proved via response headers and a synchronous SQLAlchemy cursor
  event that counts the actual SELECTs sent to PostgreSQL);
* issuing another serial keeps the cached 404 usable;
* after a publish commits, new requests -- including requests for a tail
  serial handed over later -- see the release;
* a slow GET whose database read happened before a commit but whose response
  arrives after it can never poison the cache;
* publishing never waits for the slow read;
* database errors surface with the original 503 and are not cached;
* the cache has a hard capacity bound;
* the legacy/old site is untouched (no cache header, always reads).
"""
from __future__ import annotations

import threading
import time
from contextlib import contextmanager

import httpx
import pytest
from sqlalchemy import create_engine, event, text

from app import db as db_module
from tests.harness import Lab

LO, HI, RESERVE = 2000, 2099, 50
RESERVE_END = LO + RESERVE - 1
FOREIGN_LO = RESERVE_END + 1  # 2050


@pytest.fixture(scope="module")
def lab():
    lab = Lab().start()
    try:
        yield lab
    finally:
        lab.stop()


@pytest.fixture()
def sites(lab):
    for site in (lab.old, lab.new):
        pg = lab.pg_old if site is lab.old else lab.pg_new
        e = create_engine(pg.url())
        with e.begin() as c:
            c.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"))
        e.dispose()
        site.stop()
        site.start()
        site.app.state.slow_read = None
        with site.client() as c:
            r = c.post("/api/config", json={"lo": LO, "hi": HI, "reserve": RESERVE})
            assert r.status_code == 200, r.text
    yield lab.old, lab.new
    lab.new.app.state.slow_read = None


def publish(site, title, client_ref=None):
    with site.client() as c:
        body = {"title": title}
        if client_ref:
            body["client_ref"] = client_ref
        return c.post("/api/releases", json=body)


def get(site, serial):
    with site.client() as c:
        return c.get(f"/api/releases/{serial}")


@contextmanager
def count_releases_reads(server):
    """Count SELECT statements touching the releases table on this app engine.

    Uses a SQLAlchemy cursor event rather than pg_stat_* because the bundled
    pgserver stats collector flushes lazily (observed multi-second delays),
    which makes the database counters nondeterministic in tests.  The event
    fires synchronously when the statement is actually sent to PostgreSQL.
    """
    engine = server._engine
    state = {"reads": 0}

    def before_execute(_conn, _cursor, statement, _params, _context, _many):
        if statement.lstrip().upper().startswith("SELECT") and "FROM releases" in statement:
            state["reads"] += 1

    event.listen(engine, "before_cursor_execute", before_execute)
    try:
        yield state
    finally:
        event.remove(engine, "before_cursor_execute", before_execute)


def test_ten_polls_of_one_missing_serial_read_the_table_at_most_once(sites):
    _old, new = sites
    target = FOREIGN_LO + 99
    # Clear so the first poll below is a genuine cache MISS (no warm-up entry).
    new.app.state.neg_cache.clear()

    with count_releases_reads(new) as counter:
        started = time.monotonic()
        responses = [get(new, target) for _ in range(10)]
        elapsed = time.monotonic() - started

    assert elapsed < 1.0
    assert all(r.status_code == 404 for r in responses)
    assert responses[0].headers.get("X-Negative-Cache") == "MISS"
    assert [r.headers.get("X-Negative-Cache") for r in responses[1:]] == ["HIT"] * 9
    # Hard, deterministic proof at the SQL layer: the whole 10-request burst
    # read the releases table exactly once (the first MISS); the nine HITs
    # never reached the database.
    assert counter["reads"] == 1


def test_found_row_is_served_and_marked_miss(sites):
    _old, new = sites
    r = publish(new, "first")
    serial = r.json()["serial"]
    got = get(new, serial)
    assert got.status_code == 200
    assert got.headers.get("X-Negative-Cache") == "MISS"
    assert got.json()["serial"] == serial


def test_issuing_another_serial_keeps_unrelated_404_cached(sites):
    _old, new = sites
    watched = FOREIGN_LO + 80
    assert get(new, watched).headers["X-Negative-Cache"] == "MISS"
    assert get(new, watched).headers["X-Negative-Cache"] == "HIT"

    issued = publish(new, "other").json()["serial"]  # lowest unused: FOREIGN_LO
    assert issued == FOREIGN_LO
    # The watched serial is still absent: its verdict stays reusable.
    assert get(new, watched).headers["X-Negative-Cache"] == "HIT"
    # The issued serial itself resolves immediately, never as a cached 404.
    assert get(new, issued).status_code == 200


def test_new_request_after_commit_sees_the_release(sites):
    _old, new = sites
    # Learn which serial the next publish will allocate, cache its 404 first.
    with new.client() as c:
        target = c.get("/api/status").json()["next_serial"]
    assert get(new, target).status_code == 404  # populate the cache
    serial = publish(new, "landing").json()["serial"]
    assert serial == target
    got = get(new, target)
    assert got.status_code == 200 and got.json()["title"] == "landing"
    # And again: a positive row is never cached negatively afterwards.
    assert get(new, target).status_code == 200


def test_tail_serial_received_later_is_visible_once_issued(sites):
    old, new = sites
    # Hand the reserved tail over to the new site, then query a tail serial
    # before it is issued (it must 404 and cache), publish it, and verify the
    # post-commit lookup finds it.
    publish(old, "o0")  # 2000 committed on the old site
    with old.client() as c:
        handover = c.post("/api/handover")
    assert handover.status_code == 200, handover.text
    tail_lo = handover.json()["tail"]["lo"]  # 2001
    assert get(new, tail_lo).status_code == 404
    assert get(new, tail_lo).headers["X-Negative-Cache"] == "HIT"
    issued = publish(new, "tail-issue").json()["serial"]
    assert issued == tail_lo
    got = get(new, tail_lo)
    assert got.status_code == 200 and got.json()["serial"] == tail_lo


def test_slow_read_interleaved_with_publish_never_poisons_cache(sites, lab):
    _old, new = sites
    with new.client() as c:
        target = c.get("/api/status").json()["next_serial"]
    proceed = threading.Event()

    real_get_release = db_module.get_release

    def slow_get_release(conn, serial, _real=real_get_release):
        row = _real(conn, serial)  # query runs while the row is still absent
        if serial == target:
            proceed.wait(5.0)       # hold the response until release is done
        return row

    def target_query_in_flight() -> bool:
        e = create_engine(lab.pg_new.url())
        try:
            with e.begin() as c:
                n = c.execute(
                    text(
                        "SELECT count(*) FROM pg_stat_activity "
                        "WHERE datname = current_database() "
                        "AND pid <> pg_backend_pid() "
                        "AND query LIKE '%FROM releases%'"
                    )
                ).scalar_one()
            return int(n) > 0
        finally:
            e.dispose()

    db_module.get_release = slow_get_release
    try:
        worker = threading.Thread(target=get, args=(new, target))
        worker.start()
        # Wait until the held query is genuinely executing inside PostgreSQL
        # (its snapshot predates the publish we are about to commit).
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and not target_query_in_flight():
            time.sleep(0.01)
        assert target_query_in_flight(), "slow GET never reached the database"

        t0 = time.monotonic()
        serial = publish(new, "raced").json()["serial"]
        publish_elapsed = time.monotonic() - t0
        assert serial == target
        proceed.set()
        worker.join(timeout=10)
        assert not worker.is_alive()
    finally:
        proceed.set()
        db_module.get_release = real_get_release

    # Publishing did not wait on the slow read (GET takes no advisory lock);
    # allow generous CI slack while still proving non-blocking.
    assert publish_elapsed < 2.0, publish_elapsed

    # The late 404 must not have been cached.  The very next request reads the
    # committed row; a poisoned cache would answer 404 instead.
    for _ in range(3):
        got = get(new, target)
        assert got.status_code == 200, got.text
        assert got.json()["serial"] == target


def test_database_error_keeps_original_503_and_is_not_cached(sites, lab):
    _old, new = sites
    target = FOREIGN_LO + 50
    # Clear first so the later failure cannot be mistaken for a cached entry;
    # then take the database down underneath the app and wait for the port to
    # close, so the request is guaranteed to hit an unreachable database.
    new.app.state.neg_cache.clear()
    assert len(new.app.state.neg_cache) == 0

    pg = lab.pg_new
    pg.stop("fast")
    pg.wait_until_down()
    try:
        with httpx.Client(base_url=new.base_url, timeout=10.0) as c:
            r = c.get(f"/api/releases/{target}")
        assert r.status_code == 503
        assert r.json()["detail"]["code"] == "database_unavailable"
        # The error must not have been remembered as a 404.
        assert len(new.app.state.neg_cache) == 0
    finally:
        pg.start()

    # Once the database is reachable again the original semantics return;
    # pool_pre_ping discards the dead connections transparently.
    deadline = time.time() + 30
    r = None
    while time.time() < deadline:
        r = get(new, target)
        if r.status_code != 503:
            break
        time.sleep(0.5)
    assert r is not None and r.status_code == 404
    assert r.headers.get("X-Negative-Cache") in ("MISS", "STALE")


def test_cache_has_a_hard_capacity_bound(sites):
    _old, new = sites
    # Swap in a tiny cache so the eviction limit is reached quickly and TTL
    # expiry cannot interfere; restore the real one afterwards.  The endpoint
    # closes over the factory-local ``neg_cache`` name, so reach it through
    # the endpoint's closure cells.
    from app.negative_cache import NegativeReleaseCache

    endpoint = None
    for route in new.app.routes:
        if getattr(route, "path", None) == "/api/releases/{serial}":
            endpoint = route.endpoint
    assert endpoint is not None and endpoint.__closure__
    cell = next(c for c in endpoint.__closure__
                if isinstance(c.cell_contents, NegativeReleaseCache))
    original = cell.cell_contents
    tiny = NegativeReleaseCache(ttl_seconds=60.0, max_entries=8)
    cell.cell_contents = tiny
    try:
        for i in range(13):
            r = get(new, FOREIGN_LO + 1000 + i)
            assert r.status_code == 404
        assert len(tiny) == 8  # hard cap, oldest LRU entries evicted
        assert tiny.misses == 13
    finally:
        cell.cell_contents = original


def test_legacy_site_has_no_negative_cache(sites):
    old, _new = sites
    r1 = get(old, LO + 40)
    r2 = get(old, LO + 40)
    assert r1.status_code == 404 and r2.status_code == 404
    assert "X-Negative-Cache" not in r1.headers
    assert "X-Negative-Cache" not in r2.headers
    assert old.app.state.neg_cache is None
