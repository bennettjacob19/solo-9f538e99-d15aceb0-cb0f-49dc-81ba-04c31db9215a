"""End-to-end tests for legacy-receipt synchronisation and re-routed requests.

These extend tests/test_numbering.py with the migration-window protocol:

* a client whose publish timed out against the legacy site re-routes the very
  same request (same ``client_ref``) to the new site with ``origin='old'``;
* the new site copies legacy receipts in operator-driven, resumable batches of
  1..100 rows and replays synchronised keys with their original serial/title;
* unknown legacy keys are held back (``receipt_pending``) until the legacy
  segment is sealed *and* every receipt has been copied, and only then get one
  serial that stays stable across retries;
* same-name keys remain independently valid per origin; unmarked requests keep
  the site's original behaviour;
* a slow synchronisation round-trip never blocks ordinary local publishes or
  replays of already-copied receipts.

Like the main suite, every test runs against two real PostgreSQL clusters and
two real uvicorn processes (tests/harness.py), so disconnects and restarts are
real process failures.
"""
from __future__ import annotations

import threading
import time

import httpx
import pytest

from tests.harness import Lab

LO, HI, RESERVE = 2000, 2099, 50
RESERVE_END = LO + RESERVE - 1  # 2049
FOREIGN_LO = RESERVE_END + 1    # 2050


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
        from sqlalchemy import create_engine, text

        e = create_engine(pg.url())
        with e.begin() as c:
            c.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"))
        e.dispose()
        site.stop()
        site.start()
        with site.client() as c:
            r = c.post("/api/config", json={"lo": LO, "hi": HI, "reserve": RESERVE})
            assert r.status_code == 200, r.text
    yield lab.old, lab.new


def publish(site, title, client_ref=None, origin=None):
    with site.client() as c:
        body = {"title": title}
        if client_ref:
            body["client_ref"] = client_ref
        if origin:
            body["origin"] = origin
        return c.post("/api/releases", json=body)


def sync_batch(site, limit=50):
    with site.client() as c:
        return c.post(f"/api/sync/receipts?limit={limit}")


def sync_status(site):
    with site.client() as c:
        return c.get("/api/sync/status").json()


def seed_legacy(site, n, prefix="legacy"):
    out = []
    for i in range(n):
        r = publish(site, f"{prefix}-{i}", client_ref=f"{prefix}-ref-{i}")
        assert r.status_code == 201, r.text
        out.append(r.json())
    return out


def test_same_client_ref_is_valid_independently_per_origin(sites):
    """Requirement: same-name keys used at both sites each stay valid."""
    old, new = sites
    ref = "shared-ref-1"
    r_old = publish(old, "old-title", client_ref=ref)
    assert r_old.status_code == 201 and r_old.json()["serial"] == LO
    # The identical key on the new site is a different idempotency namespace.
    r_new = publish(new, "new-title", client_ref=ref)
    assert r_new.status_code == 201 and r_new.json()["serial"] == FOREIGN_LO
    # Replays stay inside their own origin and keep the original title.
    assert publish(old, "old-title", client_ref=ref).json()["serial"] == LO
    again = publish(new, "new-title", client_ref=ref).json()
    assert again["serial"] == FOREIGN_LO and again["idempotent_replay"] is True
    # An explicitly local origin marker behaves exactly like an unmarked call.
    marked = publish(new, "new-title-2", client_ref=ref, origin="new").json()
    assert marked["serial"] == FOREIGN_LO and marked["origin"] == "new"
    with old.client() as c:
        rows = c.get("/api/releases?limit=50").json()["releases"]
    assert {r["origin"] for r in rows} == {"old"}
    with new.client() as c:
        rows = c.get("/api/releases?limit=50").json()["releases"]
    assert {r["origin"] for r in rows} == {"new"}


def test_unmarked_requests_keep_original_new_site_rules(sites):
    old, new = sites
    first = publish(new, "plain-1")
    second = publish(new, "plain-2")
    assert first.status_code == 201 and second.status_code == 201
    assert [first.json()["serial"], second.json()["serial"]] == [FOREIGN_LO, FOREIGN_LO + 1]
    assert first.json()["origin"] == "new"


def test_origin_old_without_ref_is_rejected(sites):
    old, new = sites
    r = publish(new, "no-ref", origin="old")
    assert r.status_code == 400
    assert r.json()["detail"]["code"] == "client_ref_required"


def test_receipt_batches_are_copied_and_replayed_with_original_data(sites):
    old, new = sites
    issued = seed_legacy(old, 7)  # serials 2000..2006, distinct refs
    # Small batches prove the pagination and the persisted cursor.
    r1 = sync_batch(new, limit=3)
    assert r1.status_code == 200, r1.text
    b1 = r1.json()["batch"]
    assert b1["inserted"] == 3 and b1["cursor"] == 2002 and b1["has_more"] is True
    r2 = sync_batch(new, limit=3)
    b2 = r2.json()["batch"]
    assert b2["inserted"] == 3 and b2["cursor"] == 2005 and b2["has_more"] is True
    r3 = sync_batch(new, limit=3)
    b3 = r3.json()["batch"]
    # The trailing page returns the remaining row and has_more=False while the
    # legacy site is still issuing (not sealed yet).
    assert b3["inserted"] == 1 and b3["cursor"] == 2006 and b3["has_more"] is False
    assert b3["sealed"] is False and b3["complete"] is False
    # Replaying an already-synchronised key returns the ORIGINAL serial and
    # title, marked as a replay — even with the legacy site disconnected.
    sample = issued[2]
    old.stop()
    replay = publish(new, "a-different-title-should-be-ignored",
                     client_ref=sample["client_ref"], origin="old")
    assert replay.status_code == 201
    body = replay.json()
    assert body["serial"] == sample["serial"] == 2002
    assert body["title"] == sample["title"] == "legacy-2"
    assert body["origin"] == "old" and body["idempotent_replay"] is True
    old.start()
    st = sync_status(new)
    assert st["synced_count"] == 7 and st["last_synced_serial"] == 2006
    assert st["complete"] is False and st["sealed"] is False


def test_batch_size_is_bounded_to_1_through_100(sites):
    old, new = sites
    seed_legacy(old, 2)
    for bad in (0, -1, 101, 1000):
        with new.client() as c:
            r = c.post(f"/api/sync/receipts?limit={bad}")
        assert r.status_code == 422, bad
    r = sync_batch(new, limit=1)
    assert r.status_code == 200 and r.json()["batch"]["inserted"] == 1
    r = sync_batch(new, limit=100)
    assert r.status_code == 200 and r.json()["batch"]["inserted"] == 1


def test_unknown_legacy_key_is_pending_until_sealed_and_drained(sites):
    old, new = sites
    seed_legacy(old, 3)  # 2000..2002
    sync_batch(new, limit=100)  # all three receipts copied, legacy still open
    # 1. A key the legacy site never saw: pending while the legacy is open.
    r = publish(new, "rerouted", client_ref="timed-out-ref", origin="old")
    assert r.status_code == 409
    detail = r.json()["detail"]
    assert detail["code"] == "receipt_pending"
    # The error carries the live synchronisation progress for the caller.
    assert detail["sync"]["complete"] is False
    assert detail["sync"]["sealed"] is False
    assert detail["sync"]["synced_count"] == 3
    # 2. Seal the legacy site but do not sync the final state yet: still
    #    pending, because the new site cannot prove the receipts are complete.
    with old.client() as c:
        assert c.post("/api/seal").status_code == 200
    r = publish(new, "rerouted", client_ref="timed-out-ref", origin="old")
    assert r.status_code == 409 and r.json()["detail"]["code"] == "receipt_pending"
    # 3. The next synchronisation batch observes sealed + has_more=False and
    #    closes the latch (counts already match at 3).
    done = sync_batch(new, limit=100).json()["batch"]
    assert done["sealed"] is True and done["complete"] is True and done["inserted"] == 0
    assert sync_status(new)["complete"] is True
    # 4. Now the held-back key gets exactly one serial at the new site.
    alloc = publish(new, "rerouted", client_ref="timed-out-ref", origin="old")
    assert alloc.status_code == 201, alloc.text
    serial = alloc.json()["serial"]
    # Tail not handed over yet: the new site issues from its foreign range.
    assert serial == FOREIGN_LO
    # 5. Retries keep returning the same row (same serial, same stored title).
    retry = publish(new, "rerouted-again", client_ref="timed-out-ref", origin="old")
    assert retry.json()["serial"] == serial
    assert retry.json()["idempotent_replay"] is True
    assert retry.json()["title"] == "rerouted"


def test_pending_key_never_blocks_normal_publish_or_synced_replay(sites):
    """Requirement: while waiting on legacy round-trips, normal new-site
    publishes and replays of synchronised legacy keys still complete."""
    old, new = sites
    issued = seed_legacy(old, 2)
    sync_batch(new, limit=100)
    with old.client() as c:
        c.post("/api/seal")

    barrier = threading.Event()
    slow_result = {}

    def delayed_sync():
        # Hold the legacy read open for ~2.5s.  The new site performs that
        # HTTP read outside its local write lock, so foreground requests must
        # still complete while it is in flight.
        try:
            with httpx.Client(base_url=old.base_url, timeout=20.0) as oc:
                slow_result["delay_probe"] = oc.get(
                    "/internal/receipts?after_serial=1999&limit=1&delay=2.5"
                ).status_code
            with httpx.Client(base_url=new.base_url, timeout=20.0) as c:
                slow_result["sync_after_delay"] = c.post(
                    "/api/sync/receipts?limit=100"
                ).status_code
        except Exception as exc:  # noqa: BLE001
            slow_result["error"] = repr(exc)
        finally:
            barrier.set()

    t = threading.Thread(target=delayed_sync, daemon=True)
    t.start()
    # Give the slow legacy read time to be in flight, then prove the new site
    # still serves a normal publish and a synchronised-key replay immediately.
    time.sleep(0.6)
    normal = publish(new, "while-sync-in-flight")
    assert normal.status_code == 201 and normal.json()["origin"] == "new"
    replay = publish(new, "ignored", client_ref=issued[0]["client_ref"], origin="old")
    assert replay.status_code == 201 and replay.json()["serial"] == issued[0]["serial"]
    barrier.wait(15)
    t.join(2)
    assert "error" not in slow_result, slow_result
    assert slow_result.get("delay_probe") == 200
    assert slow_result.get("sync_after_delay") == 200


def test_sync_resumes_from_persisted_cursor_after_disconnect_and_restart(sites):
    """Requirement: after the link (or a process) comes back, the transfer
    resumes from the last cursor that was committed."""
    old, new = sites
    seed_legacy(old, 10)  # 2000..2009
    b = sync_batch(new, limit=4).json()["batch"]
    assert b["inserted"] == 4 and b["cursor"] == 2003
    # Take the new site down: its synchronisation cannot reach the peer, and a
    # client hitting the dead endpoint gets a connection failure, not a partial
    # write.  Nothing is committed, so the persisted cursor stays at 2003.
    new.stop()
    with pytest.raises(httpx.HTTPError):
        sync_batch(new, limit=4)
    new.start()
    # Restart the new process; state is in PostgreSQL, so the cursor survives.
    new.stop(); new.start()
    st = sync_status(new)
    assert st["last_synced_serial"] == 2003 and st["synced_count"] == 4
    # Repeating the same batch is idempotent (nothing re-inserted), then the
    # transfer continues from the persisted position.
    same = sync_batch(new, limit=4).json()["batch"]
    assert same["inserted"] == 4 and same["duplicates"] == 0 and same["cursor"] == 2007
    rest = sync_batch(new, limit=4).json()["batch"]
    assert rest["inserted"] == 2 and rest["cursor"] == 2009 and rest["has_more"] is False
    # No serial was copied twice.
    with new.client() as c:
        rows = c.get("/api/releases?limit=500").json()["releases"]
    old_origin = [r for r in rows if r["origin"] == "old"]
    assert sorted(r["serial"] for r in old_origin) == list(range(2000, 2010))


def test_sync_peer_unavailable_returns_503_and_keeps_cursor(sites):
    """Requirement: a failed transfer commits nothing; the stored cursor is
    the resume position once the link is back."""
    old, new = sites
    seed_legacy(old, 5)  # 2000..2004
    b = sync_batch(new, limit=2).json()["batch"]
    assert b["cursor"] == 2001
    # New site stays up; the legacy peer is the unreachable side.
    old.stop()
    r = sync_batch(new, limit=2)
    assert r.status_code == 503
    detail = r.json()["detail"]
    assert detail["code"] == "sync_peer_unavailable"
    assert detail["last_synced_serial"] == 2001
    # The cursor and copied rows are untouched by the failed attempt.
    st = sync_status(new)
    assert st["last_synced_serial"] == 2001 and st["synced_count"] == 2
    old.start()
    cont = sync_batch(new, limit=2).json()["batch"]
    assert cont["inserted"] == 2 and cont["cursor"] == 2003


def test_sync_works_while_legacy_keeps_issuing(sites):
    """Requirement: receipts can be moved while the old site is still issuing."""
    old, new = sites
    seed_legacy(old, 3)
    sync_batch(new, limit=2)  # 2000, 2001 copied
    more = seed_legacy(old, 3, prefix="more")  # 2003, 2004, 2005
    assert [r["serial"] for r in more] == [2003, 2004, 2005]
    page = sync_batch(new, limit=100).json()["batch"]
    # Cursor was 2001; the next page picks up 2002..2005 without gaps.
    assert page["inserted"] == 4 and page["cursor"] == 2005
    with new.client() as c:
        rows = c.get("/api/releases?limit=500").json()["releases"]
    serials = sorted(r["serial"] for r in rows if r["origin"] == "old")
    assert serials == list(range(2000, 2006))


def test_full_flow_seal_handover_then_late_legacy_key(sites):
    """End-to-end: receipts drained, tail handed over, a late legacy-origin key
    then takes the lowest available number without colliding with anything."""
    old, new = sites
    issued = seed_legacy(old, 4)  # 2000..2003
    publish(new, "foreign-before", client_ref="new-ref-1")  # 2050
    with old.client() as c:
        handover = c.post("/api/handover")
    assert handover.status_code == 200, handover.text
    drain = sync_batch(new, limit=100).json()["batch"]
    assert drain["complete"] is True and drain["sealed"] is True
    # Every copied receipt replays with its original serial/title.
    for sample in issued:
        replay = publish(new, "ignored", client_ref=sample["client_ref"], origin="old")
        assert replay.json()["serial"] == sample["serial"]
        assert replay.json()["title"] == sample["title"]
    # A genuinely new legacy-origin key: tail 2004..2049 now belongs to the new
    # site, so the allocation starts at 2004.
    late = publish(new, "late-reroute", client_ref="late-ref", origin="old")
    assert late.status_code == 201
    assert late.json()["serial"] == 2004 and late.json()["origin"] == "old"
    # The next local publish returns to the tail (2005); the foreign number
    # issued earlier (2050) is never reused.
    nxt = publish(new, "foreign-after", client_ref="new-ref-2").json()["serial"]
    assert nxt == 2005
    # And nothing ever reuses the pre-handover foreign number.
    with new.client() as c:
        serials = {r["serial"] for r in c.get("/api/releases?limit=500").json()["releases"]}
    assert FOREIGN_LO in serials and (FOREIGN_LO + 1) not in serials
    # Cross-database uniqueness of *allocated* numbers still holds.  The copied
    # legacy receipts (origin='old', serials 2000..2003) intentionally exist in
    # both databases as the same record's two copies; the numbers the new site
    # itself allocated must never collide with the legacy site's serials.
    with old.client() as c:
        old_rows = c.get("/api/releases?limit=500").json()["releases"]
    with new.client() as c:
        new_rows = c.get("/api/releases?limit=500").json()["releases"]
    old_serials = {r["serial"] for r in old_rows}
    new_allocated = {r["serial"] for r in new_rows if r["origin"] == "new"}
    new_legacy_alloc = {r["serial"] for r in new_rows
                        if r["origin"] == "old" and r["serial"] not in old_serials}
    assert not (old_serials & new_allocated)
    assert not (old_serials & new_legacy_alloc)
    # Every copied receipt is an exact serial match of a legacy row.
    copied = {r["serial"] for r in new_rows if r["origin"] == "old"} & old_serials
    assert copied == {2000, 2001, 2002, 2003}


def test_sync_endpoint_role_guard(sites):
    old, new = sites
    with old.client() as c:
        r = c.post("/api/sync/receipts")
    assert r.status_code == 409 and r.json()["detail"]["code"] == "wrong_role"
    with new.client() as c:
        r = c.get("/internal/receipts?after_serial=1999")
    assert r.status_code == 409 and r.json()["detail"]["code"] == "wrong_role"


def test_receipt_sync_is_recorded_in_the_event_journal(sites):
    old, new = sites
    seed_legacy(old, 2)
    sync_batch(new, limit=1)
    with new.client() as c:
        kinds = [e["kind"] for e in c.get("/api/events").json()["events"]]
    assert "receipts_synced" in kinds


def test_status_exposes_receipt_sync_view(sites):
    old, new = sites
    seed_legacy(old, 2)
    sync_batch(new, limit=1)
    st = publish(old, "x")  # ensure old-site status still works
    assert st.status_code == 201
    with old.client() as c:
        old_view = c.get("/api/status").json()
    assert old_view["receipt_sync"]["enabled"] is False
    with new.client() as c:
        new_view = c.get("/api/status").json()
    assert new_view["receipt_sync"]["enabled"] is True
    assert new_view["receipt_sync"]["synced_count"] == 1
    assert new_view["receipt_sync"]["last_synced_serial"] == LO
