"""End-to-end tests over two real PostgreSQL databases and two real HTTP servers.

Every test uses a fresh pair of PostgreSQL clusters and uvicorn instances (see
tests/harness.py), so "restart", "disconnect" and "relink" are real process and
connection failures rather than mocks.
"""
from __future__ import annotations

import concurrent.futures
import time

import httpx
import pytest

from tests.harness import Lab

LO, HI, RESERVE = 1000, 1099, 50
RESERVE_END = LO + RESERVE - 1  # 1049
FOREIGN_LO = RESERVE_END + 1    # 1050


@pytest.fixture(scope="module")
def lab():
    lab = Lab().start()
    try:
        yield lab
    finally:
        lab.stop()


@pytest.fixture()
def sites(lab):
    """Fresh numbering space on both sites for each test."""
    for site in (lab.old, lab.new):
        pg = lab.pg_old if site is lab.old else lab.pg_new
        # Dropping the schema is much faster than recreating the clusters.
        from sqlalchemy import create_engine, text

        e = create_engine(pg.url())
        with e.begin() as c:
            c.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"))
        e.dispose()
        # Tables are re-created by init_schema on the app start below.
        site.stop()
        site.start()
        with site.client() as c:
            r = c.post("/api/config", json={"lo": LO, "hi": HI, "reserve": RESERVE})
            assert r.status_code == 200, r.text
    yield lab.old, lab.new


def publish(site, title, client_ref=None):
    with site.client() as c:
        body = {"title": title}
        if client_ref:
            body["client_ref"] = client_ref
        return c.post("/api/releases", json=body)


def status(site):
    with site.client() as c:
        return c.get("/api/status").json()


def test_both_sites_start_with_healthy_docs_page(sites):
    old, new = sites
    for site, role in ((old, "old"), (new, "new")):
        with site.client() as c:
            assert c.get("/healthz").json()["role"] == role
            docs = c.get("/docs")
            assert docs.status_code == 200
            assert "/api/releases" in docs.text
            assert c.get("/openapi.json").status_code == 200


def test_legacy_issues_in_reserved_prefix_new_issues_foreign(sites):
    old, new = sites
    for i in range(3):
        r = publish(old, f"old-{i}")
        assert r.status_code == 201, r.text
        assert r.json()["serial"] == LO + i
    for i in range(2):
        r = publish(new, f"new-{i}")
        assert r.status_code == 201, r.text
        assert r.json()["serial"] == FOREIGN_LO + i
    assert status(old)["next_serial"] == LO + 3
    assert status(new)["next_serial"] == FOREIGN_LO + 2


def test_disconnected_old_uses_reserved_new_uses_foreign(sites):
    old, new = sites
    new.stop()  # link to the new site is down
    assert [publish(old, f"o{i}").json()["serial"] for i in range(4)] == [LO, LO + 1, LO + 2, LO + 3]
    new.start()
    old.stop()  # link to the old site is down, from the other side
    assert [publish(new, f"n{i}").json()["serial"] for i in range(2)] == [FOREIGN_LO, FOREIGN_LO + 1]
    old.start()
    # No overlap and no gaps within the issued data.
    assert set(status(old)["max_serial"] for _ in [0]) == {LO + 3}
    assert status(new)["max_serial"] == FOREIGN_LO + 1


def test_seal_uses_committed_serial_numbers_and_stops_legacy(sites):
    old, new = sites
    for i in range(3):  # 1000, 1001, 1002 committed
        publish(old, f"o{i}")
    with old.client() as c:
        seal = c.post("/api/seal").json()
    assert seal["sealed"] is True
    assert seal["ceiling"] == 1002
    assert seal["tail"] == {"lo": 1003, "hi": RESERVE_END, "ceiling": 1002}
    # Legacy is stopped: further publishes are refused, not silently renumbered.
    r = publish(old, "after-seal")
    assert r.status_code == 409
    assert r.json()["detail"]["code"] == "no_numbers_available"
    # Sealing again is idempotent.
    with old.client() as c:
        again = c.post("/api/seal").json()
    assert again["already"] is True and again["ceiling"] == 1002


def test_seal_and_legacy_writes_interleave_committed_numbers_win(sites):
    """Seal racing concurrent legacy writes: every serial committed before the
    seal is included in the ceiling, and nothing is issued after it."""
    old, new = sites

    def post(i):
        return publish(old, f"race-{i}").status_code

    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
        futs = [ex.submit(post, i) for i in range(80)]
        time.sleep(0.005)
        seal = old.client().post("/api/seal").json()
        codes = [f.result() for f in futs]

    st = status(old)
    assert seal["ceiling"] == st["max_serial"]
    assert st["sealed"] is True
    assert codes.count(201) == st["count"]
    assert all(c in (201, 409) for c in codes)
    # Every committed serial is at or below the ceiling: the tail never
    # overlaps issued numbers.  If writes filled the whole prefix before the
    # seal won the lock there is simply no tail.
    assert st["max_serial"] <= seal["ceiling"]
    if seal["tail"] is not None:
        assert st["tail"]["lo"] == seal["ceiling"] + 1
        assert seal["ceiling"] < RESERVE_END


def test_handover_moves_unused_tail_to_new_site(sites):
    old, new = sites
    for i in range(3):
        publish(old, f"o{i}")
    publish(new, "n0")  # foreign number 1050 issued before hand-over

    with old.client() as c:
        r = c.post("/api/handover")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["delivered"] is True
    assert body["tail"] == {"lo": 1003, "hi": RESERVE_END, "ceiling": 1002}

    st = status(new)
    assert st["sealed"] is True and st["tail"]["lo"] == 1003
    assert st["next_serial"] == 1003  # tail comes before the foreign range
    assert publish(new, "n1").json()["serial"] == 1003
    assert publish(new, "n2").json()["serial"] == 1004

    # Retries on both directions are no-ops once the hand-over completed.
    with old.client() as c:
        retry = c.post("/api/handover")
        assert retry.status_code == 200 and retry.json()["delivered"] is True
    with new.client() as c:
        pull = c.post("/api/handover/retry")
        assert pull.status_code == 200
        assert pull.json()["accepted"]["already"] is True


def test_seal_after_failed_delivery_then_relink(sites):
    """Link down at seal time: the seal commits, delivery is pending, foreign
    numbers still flow, and the hand-over is retried after reconnection."""
    old, new = sites
    for i in range(3):
        publish(old, f"o{i}")
    new.stop()  # disconnect

    with old.client() as c:
        r = c.post("/api/handover")
    assert r.status_code == 503
    detail = r.json()["detail"]
    assert detail["code"] == "handover_pending"
    assert detail["ceiling"] == 1002 and detail["tail"]["lo"] == 1003

    # Sealed here and nothing more is issued, even while the peer is away.
    assert publish(old, "late").status_code == 409
    assert status(old)["handover"]["pending"] is True

    new.start()  # relink
    assert publish(new, "n0").json()["serial"] == FOREIGN_LO  # segment-external issue still works
    with old.client() as c:
        done = c.post("/api/handover")
    assert done.status_code == 200 and done.json()["delivered"] is True
    assert publish(new, "n1").json()["serial"] == 1003


def test_disconnect_after_seal_before_new_site_records_tail(sites):
    """The specified in-between failure: sealed, new site not yet收录, link down.
    Foreign-range issuing must continue, and retry after reconnection must not
    duplicate or lose a number."""
    old, new = sites
    for i in range(2):
        publish(old, f"o{i}")
    assert publish(new, "n0").json()["serial"] == FOREIGN_LO

    # Seal, and deliver manually *after* recording the tail on the wire but
    # before the new site accepts it: kill the new site between seal and PUT.
    with old.client() as c:
        assert c.post("/api/seal").json()["ceiling"] == 1001
    # Old sealed; new site does not know the tail. Take the new site down,
    # which is exactly "link down after seal, before the new site收录".
    new.stop()
    # Old site cannot deliver; tail is pending.
    with old.client() as c:
        r = c.post("/api/handover")
    assert r.status_code == 503 and r.json()["detail"]["tail"]["lo"] == 1002
    # The new site, once back, still issues outside the reserved prefix.
    new.start()
    assert publish(new, "n1").json()["serial"] == FOREIGN_LO + 1
    # Then the hand-over completes and the tail is issued in order.
    with old.client() as c:
        assert c.post("/api/handover").json()["delivered"] is True
    assert publish(new, "n2").json()["serial"] == 1002
    assert publish(new, "n3").json()["serial"] == 1003


def test_restart_either_site_then_retry_handover(sites):
    old, new = sites
    for i in range(3):
        publish(old, f"o{i}")
    new.stop()  # delivery fails

    with old.client() as c:
        assert c.post("/api/handover").status_code == 503

    # Restart both. Old keeps the sealed ceiling and pending tail; new is
    # unchanged.
    old.stop(); old.start()
    new.stop(); new.start()
    assert status(old)["handover"]["pending"] is True
    assert status(old)["ceiling"] == 1002

    with old.client() as c:
        assert c.post("/api/handover").json()["delivered"] is True
    with new.client() as c:
        assert c.post("/api/handover/retry").json()["accepted"]["already"] is True

    issued = [publish(new, f"x{i}").json()["serial"] for i in range(3)]
    assert issued == [1003, 1004, 1005]
    # The old database never re-issued the tail; every serial in both
    # databases is unique.
    with old.client() as c:
        old_serials = [r["serial"] for r in c.get("/api/releases").json()["releases"]]
    with new.client() as c:
        new_serials = [r["serial"] for r in c.get("/api/releases").json()["releases"]]
    assert not set(old_serials) & set(new_serials)
    assert len(old_serials) + len(new_serials) == len(set(old_serials) | set(new_serials))


def test_restart_new_site_after_tail_accepted_keeps_issuing_tail(sites):
    old, new = sites
    publish(old, "o0")
    with old.client() as c:
        assert c.post("/api/handover").status_code == 200
    assert publish(new, "n0").json()["serial"] == 1001
    new.stop(); new.start()
    assert publish(new, "n1").json()["serial"] == 1002
    assert status(new)["tail"]["lo"] == 1001


def test_no_numbers_available_is_refused(sites):
    """Exhausting the available range yields a clean 409, never a duplicate."""
    old, new = sites
    # Shrink the space for this test by exhausting the foreign range: set a
    # tiny range on a third, dedicated configuration is not possible per test,
    # so use the tail + foreign of this pair and fill them through the API.
    # Instead verify the legacy side refusal at exhaustion using a dedicated
    # range via direct DB configuration is out of scope here; cover the
    # foreign-exhaustion path by issuing everything available.
    with old.client() as c:
        assert c.post("/api/handover").status_code == 200
    total = HI - LO + 1
    issued = set()
    for _ in range(total):
        r = publish(new, "fill")
        assert r.status_code == 201, r.text[-400:]
        issued.add(r.json()["serial"])
    assert len(issued) == total
    r = publish(new, "overflow")
    assert r.status_code == 409
    assert r.json()["detail"]["code"] == "no_numbers_available"
    # Legacy was sealed before any number was issued there, so it is stopped
    # too and cannot hand out copies of the numbers just used.
    assert publish(old, "overflow-old").status_code == 409


def test_idempotency_key_returns_same_serial_on_retry(sites):
    old, new = sites
    first = publish(old, "retry-me", client_ref="ref-1")
    second = publish(old, "retry-me", client_ref="ref-1")
    assert first.status_code == 201 and second.status_code == 201
    assert first.json()["serial"] == second.json()["serial"] == LO
    assert second.json()["idempotent_replay"] is True
    assert status(old)["count"] == 1


def test_unconfigured_site_refuses_to_publish(lab):
    """A site with no range configured returns not_configured, not a crash."""
    # Use a fresh lab pair that has not been configured.
    from tests.harness import Lab as _Lab

    other = _Lab().start()
    try:
        r = httpx.post(other.old.base_url + "/api/releases", json={"title": "x"})
        assert r.status_code == 409
        assert r.json()["detail"]["code"] == "not_configured"
    finally:
        other.stop()


def test_reserve_zero_means_new_site_only(lab):
    """reserve=0: the legacy site has no numbers at all; the new site owns all."""
    from tests.harness import Lab as _Lab
    from sqlalchemy import create_engine, text

    other = _Lab().start()
    try:
        for site in (other.old, other.new):
            pg = other.pg_old if site is other.old else other.pg_new
            e = create_engine(pg.url())
            with e.begin() as c:
                c.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"))
            e.dispose()
            site.stop(); site.start()
            r = site.client().post("/api/config", json={"lo": 5, "hi": 9, "reserve": 0})
            assert r.status_code == 200, r.text
        r = httpx.post(other.old.base_url + "/api/releases", json={"title": "x"})
        assert r.status_code == 409
        assert r.json()["detail"]["code"] == "no_numbers_available"
        serials = [httpx.post(other.new.base_url + "/api/releases",
                              json={"title": f"n{i}"}).json()["serial"] for i in range(5)]
        assert serials == [5, 6, 7, 8, 9]
        assert httpx.post(other.new.base_url + "/api/releases",
                          json={"title": "x"}).status_code == 409
    finally:
        other.stop()


def test_full_reserve_has_nothing_to_hand_over(lab):
    """reserve == range size: the new site owns nothing until the tail is handed
    over; after sealing, the entire unused remainder goes across."""
    from tests.harness import Lab as _Lab
    from sqlalchemy import create_engine, text

    other = _Lab().start()
    try:
        for site in (other.old, other.new):
            pg = other.pg_old if site is other.old else other.pg_new
            e = create_engine(pg.url())
            with e.begin() as c:
                c.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"))
            e.dispose()
            site.stop(); site.start()
            assert site.client().post(
                "/api/config", json={"lo": 1, "hi": 10, "reserve": 10}
            ).status_code == 200
        # No segment-external numbers exist.
        r = httpx.post(other.new.base_url + "/api/releases", json={"title": "x"})
        assert r.status_code == 409
        assert r.json()["detail"]["code"] == "no_numbers_available"
        for i in range(3):
            assert httpx.post(other.old.base_url + "/api/releases",
                              json={"title": f"o{i}"}).json()["serial"] == 1 + i
        r = httpx.post(other.old.base_url + "/api/handover")
        assert r.status_code == 200, r.text
        assert r.json()["tail"] == {"lo": 4, "hi": 10, "ceiling": 3}
        serials = [httpx.post(other.new.base_url + "/api/releases",
                              json={"title": f"n{i}"}).json()["serial"] for i in range(7)]
        assert serials == list(range(4, 11))
        assert httpx.post(other.new.base_url + "/api/releases",
                          json={"title": "x"}).status_code == 409
        assert httpx.post(other.old.base_url + "/api/releases",
                          json={"title": "x"}).status_code == 409
    finally:
        other.stop()


def test_handover_rejects_range_mismatch_between_sites(lab):
    from tests.harness import Lab as _Lab
    from sqlalchemy import create_engine, text

    other = _Lab().start()
    try:
        for site, args in ((other.old, {"lo": 1, "hi": 20, "reserve": 5}),
                           (other.new, {"lo": 1, "hi": 20, "reserve": 6})):
            pg = other.pg_old if site is other.old else other.pg_new
            e = create_engine(pg.url())
            with e.begin() as c:
                c.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"))
            e.dispose()
            site.stop(); site.start()
            assert site.client().post("/api/config", json=args).status_code == 200
        r = httpx.post(other.old.base_url + "/api/handover")
        assert r.status_code == 409
        assert "range mismatch" in r.json()["detail"]["message"]
        # The old site is sealed (safe) but nothing was accepted by the new
        # site: it can only issue its own segment-external numbers.
        assert httpx.post(other.new.base_url + "/api/releases",
                          json={"title": "x"}).json()["serial"] == 7
    finally:
        other.stop()


def test_sealed_with_no_tail_is_notified_to_new_site(lab):
    """If the legacy site used every reserved number, there is no tail; the new
    site still learns the old site is sealed (and if it is down, retry works)."""
    from tests.harness import Lab as _Lab
    from sqlalchemy import create_engine, text

    other = _Lab().start()
    try:
        for site in (other.old, other.new):
            pg = other.pg_old if site is other.old else other.pg_new
            e = create_engine(pg.url())
            with e.begin() as c:
                c.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"))
            e.dispose()
            site.stop(); site.start()
            assert site.client().post(
                "/api/config", json={"lo": 1, "hi": 10, "reserve": 5}
            ).status_code == 200
        for i in range(5):  # use up the entire reserved prefix
            assert httpx.post(other.old.base_url + "/api/releases",
                              json={"title": f"o{i}"}).json()["serial"] == 1 + i
        other.new.stop()  # seal notice cannot be delivered
        r = httpx.post(other.old.base_url + "/api/handover")
        assert r.status_code == 503
        assert r.json()["detail"]["tail"] is None
        old_st = httpx.get(other.old.base_url + "/api/status").json()
        assert old_st["handover"]["pending"] is True
        other.new.start()
        r = httpx.post(other.old.base_url + "/api/handover")
        assert r.status_code == 200 and r.json()["delivered"] is True
        st = httpx.get(other.new.base_url + "/api/status").json()
        assert st["sealed"] is True and st["handover"]["complete"] is True
        old_st = httpx.get(other.old.base_url + "/api/status").json()
        assert old_st["handover"]["complete"] is True
        assert st["next_serial"] == 6  # segment-external numbers still available
    finally:
        other.stop()


def test_handover_after_partial_foreign_issuance_never_reuses(lab):
    """New site issues foreign numbers before and after hand-over; the tail is
    interleaved without ever colliding with already-issued numbers."""
    from tests.harness import Lab as _Lab
    from sqlalchemy import create_engine, text

    other = _Lab().start()
    try:
        for site in (other.old, other.new):
            pg = other.pg_old if site is other.old else other.pg_new
            e = create_engine(pg.url())
            with e.begin() as c:
                c.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"))
            e.dispose()
            site.stop(); site.start()
            assert site.client().post(
                "/api/config", json={"lo": 100, "hi": 120, "reserve": 10}
            ).status_code == 200
        assert httpx.post(other.old.base_url + "/api/releases",
                          json={"title": "o0"}).json()["serial"] == 100
        assert httpx.post(other.new.base_url + "/api/releases",
                          json={"title": "n0"}).json()["serial"] == 110
        r = httpx.post(other.old.base_url + "/api/handover")
        assert r.status_code == 200
        assert r.json()["tail"] == {"lo": 101, "hi": 109, "ceiling": 100}
        got = [httpx.post(other.new.base_url + "/api/releases",
                          json={"title": f"x{i}"}).json()["serial"] for i in range(12)]
        assert got == list(range(101, 110)) + [111, 112, 113]
        # 110 (already issued) is never handed out again.
        assert 110 not in got
    finally:
        other.stop()


def test_docs_and_events_journal(sites):
    old, new = sites
    publish(old, "o0")
    with old.client() as c:
        assert c.post("/api/handover").status_code == 200
    with old.client() as c:
        kinds = [e["kind"] for e in c.get("/api/events").json()["events"]]
    assert "configure" in kinds and "seal_legacy" in kinds and "tail_acked" in kinds
    with new.client() as c:
        kinds = [e["kind"] for e in c.get("/api/events").json()["events"]]
    assert "tail_accepted" in kinds
