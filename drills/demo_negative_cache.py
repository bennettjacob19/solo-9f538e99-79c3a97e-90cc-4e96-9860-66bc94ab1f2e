#!/usr/bin/env python3
"""Demonstrate the new-site negative 404 cache through the original HTTP API.

Works unchanged against the docker compose deployment:

    docker compose up -d --build
    python3 drills/demo_negative_cache.py --new http://localhost:8002

or against the local no-Docker lab (drills/labctl.py up), whose new site
listens on port 9102:

    python3 drills/labctl.py up
    python3 drills/demo_negative_cache.py --lab

The script only uses the public API (config / status / releases) plus the
observability header ``X-Negative-Cache`` (HIT/MISS/STALE); response bodies
and status codes are unchanged.  Every check prints PASS/FAIL and the process
exits non-zero if any check fails.

The "slow query crossing a publish" scenario additionally needs a test seam
that only exists on the lab harness, so it is exercised by the pytest suite
(tests/test_negative_cache_api.py); this demo covers the externally visible
cache semantics end to end.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request

DEFAULT_NEW = "http://127.0.0.1:8002"
LAB_NEW = "http://127.0.0.1:9102"
LO, HI, RESERVE = 3000, 3099, 50

failures = 0


def call(method: str, base: str, path: str, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(base + path, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            # Normalise header names: urllib's email.message lowercases them.
            headers = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, headers, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        headers = {k.lower(): v for k, v in exc.headers.items()}
        return exc.code, headers, json.loads(exc.read().decode())


def check(name: str, ok: bool, detail: str = "") -> None:
    global failures
    mark = "PASS" if ok else "FAIL"
    if not ok:
        failures += 1
    print(f"  [{mark}] {name}" + (f" -- {detail}" if detail else ""))


def wait_healthy(base: str) -> None:
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            status, _, body = call("GET", base, "/healthz")
            if status == 200 and body.get("ok"):
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"site at {base} never became healthy")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--new", default=DEFAULT_NEW, help="new site base URL")
    ap.add_argument("--lab", action="store_true", help="use the local lab URLs")
    args = ap.parse_args()
    base = LAB_NEW if args.lab else args.new

    print(f"== negative-cache demo against new site {base} ==")
    wait_healthy(base)

    # Fresh numbering space for a reproducible transcript.
    status, _, body = call("POST", base, "/api/config",
                           {"lo": LO, "hi": HI, "reserve": RESERVE})
    if status == 409:
        print("  (range already configured; reusing it)")
    else:
        check("configure range", status == 200, f"status={status} {body}")

    _, _, status_body = call("GET", base, "/api/status")
    next_serial = status_body["next_serial"]
    print(f"  next serial the new site will issue: {next_serial}")

    # -- 1. repeated polls of one unissued serial: one read, then HITs --------
    print("\n-- 1) poll one unissued serial 10 times within 1s --")
    t0 = time.monotonic()
    results = [call("GET", base, f"/api/releases/{next_serial}") for _ in range(10)]
    elapsed = time.monotonic() - t0
    states = [h.get("x-negative-cache") for _, h, _ in results]
    codes = [s for s, _, _ in results]
    check("all 10 answer 404", codes == [404] * 10, str(codes))
    check("first poll is a cache MISS (one DB read)", states[0] == "MISS", states[0])
    check("remaining 9 are cache HITs (zero DB reads)",
          states[1:] == ["HIT"] * 9, str(states[1:]))
    check("10 polls finish within 1 second", elapsed < 1.0, f"{elapsed*1000:.0f} ms")

    # -- 2. issuing another serial keeps the watched 404 usable ---------------
    print("\n-- 2) issue another serial; the watched 404 stays cached --")
    watched = next_serial + 20  # definitely not the next allocated serial
    s1, h1, _ = call("GET", base, f"/api/releases/{watched}")
    s2, h2, _ = call("GET", base, f"/api/releases/{watched}")
    check("watched serial misses then hits",
          s1 == 404 and h1.get("x-negative-cache") == "MISS"
          and h2.get("x-negative-cache") == "HIT")
    status, _, published = call("POST", base, "/api/releases", {"title": "other-release"})
    issued = published["serial"]
    check("a different serial is published", status == 201 and issued != watched,
          f"issued={issued}")
    _, h3, b3 = call("GET", base, f"/api/releases/{watched}")
    check("watched serial's 404 is still served from cache",
          h3.get("x-negative-cache") == "HIT", h3.get("x-negative-cache"))
    s4, _, b4 = call("GET", base, f"/api/releases/{issued}")
    check("the issued serial is found (200), never a cached 404",
          s4 == 200 and b4["serial"] == issued)

    # -- 3. after a commit, a fresh query for that serial sees the row --------
    print("\n-- 3) commit visibility: cached 404 is replaced by the row --")
    _, _, st = call("GET", base, "/api/status")
    target = st["next_serial"]
    s, h, _ = call("GET", base, f"/api/releases/{target}")
    check("target serial starts as a cached 404",
          s == 404 and h.get("x-negative-cache") == "MISS")
    call("POST", base, "/api/releases", {"title": "landing-release"})
    s, _, b = call("GET", base, f"/api/releases/{target}")
    check("post-commit lookup returns the committed release",
          s == 200 and b["serial"] == target and b["title"] == "landing-release")

    # -- 4. tail serial received from the old site behaves the same -----------
    print("\n-- 4) later-received tail serials are visible once issued --")
    _, _, st = call("GET", base, "/api/status")
    tail_serial = st["next_serial"]
    s, h, _ = call("GET", base, f"/api/releases/{tail_serial}")
    check("not-yet-issued tail serial 404s and caches",
          s == 404 and h.get("x-negative-cache") in ("MISS", "HIT"))
    s, _, b = call("POST", base, "/api/releases", {"title": "tail-release"})
    check("the tail serial is allocated", s == 201 and b["serial"] == tail_serial)
    s, _, b = call("GET", base, f"/api/releases/{tail_serial}")
    check("tail serial lookup now returns the row",
          s == 200 and b["serial"] == tail_serial)

    # -- 5. TTL expiry forces a fresh database read ---------------------------
    print("\n-- 5) TTL expiry: after the window a miss goes back to the DB --")
    probe = target + 40
    _, h, _ = call("GET", base, f"/api/releases/{probe}")
    check("probe enters the cache as MISS", h.get("x-negative-cache") == "MISS")
    _, h, _ = call("GET", base, f"/api/releases/{probe}")
    check("probe is served as HIT", h.get("x-negative-cache") == "HIT")
    print("  sleeping 2.5s (> NEGATIVE_CACHE_TTL=2.0s) ...")
    time.sleep(2.5)
    _, h, _ = call("GET", base, f"/api/releases/{probe}")
    check("after TTL the verdict expires and is re-read (MISS)",
          h.get("x-negative-cache") == "MISS", h.get("x-negative-cache"))

    print(f"\n== summary: {failures} failure(s) ==")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
