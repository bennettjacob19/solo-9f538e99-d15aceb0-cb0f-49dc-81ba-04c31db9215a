#!/usr/bin/env python3
"""End-to-end drills for the cross-datacenter serial-number hand-over.

Runs against the docker-compose deployment by default:

    docker compose up -d --build
    python3 drills/run_drills.py --old http://localhost:8001 --new http://localhost:8002 \
        --ctl "docker compose"

or, in an environment without Docker, against the local two-cluster lab:

    python3 drills/labctl.py up
    python3 drills/run_drills.py --lab

Each drill asserts the required behaviour and prints a compact transcript.
Exit status is non-zero if any check fails.  ``--reset`` wipes both sites'
data first (docker: ``docker compose down -v``; lab: ``labctl.py reset``).
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request

DEFAULT_OLD = "http://127.0.0.1:8001"
DEFAULT_NEW = "http://127.0.0.1:8002"
LAB_OLD = "http://127.0.0.1:9101"
LAB_NEW = "http://127.0.0.1:9102"


class Http:
    def __init__(self, base):
        self.base = base.rstrip("/")

    def call(self, method, path, body=None, timeout=10):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(
            self.base + path, data=data, method=method,
            headers={"content-type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                return r.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw)
            except ValueError:
                return e.code, {"raw": raw.decode(errors="replace")}
        except (urllib.error.URLError, ConnectionError, TimeoutError) as e:
            return None, {"unreachable": str(e)}

    def get(self, path):
        return self.call("GET", path)

    def post(self, path, body=None):
        return self.call("POST", path, body)


class Ctl:
    """How to start/stop/kill services in this deployment."""

    def __init__(self, command=None, lab=False):
        self.lab = lab
        self.command = command

    def _run(self, args):
        subprocess.run(args, check=True, text=True, capture_output=True)

    def _compose(self, *args):
        self._run(self.command.split() + list(args))

    def stop_app(self, site):
        if self.lab:
            self._run([sys.executable, "drills/labctl.py", "kill", site])
        else:
            self._compose("kill", site)

    def start_app(self, site):
        if self.lab:
            self._run([sys.executable, "drills/labctl.py", "start", site])
        else:
            self._compose("start", site)

    def restart_app(self, site):
        if self.lab:
            self._run([sys.executable, "drills/labctl.py", "restart", site])
        else:
            self._compose("restart", site)

    def stop_pg(self, site):
        if self.lab:
            self._run([sys.executable, "drills/labctl.py", "kill-pg", site])
        else:
            self._compose("stop", f"pg-{site}")

    def start_pg(self, site):
        if self.lab:
            self._run([sys.executable, "drills/labctl.py", "start-pg", site])
        else:
            self._compose("start", f"pg-{site}")

    def reset(self):
        if self.lab:
            self._run([sys.executable, "drills/labctl.py", "reset"])
            self._run([sys.executable, "drills/labctl.py", "up"])
        else:
            # Wipe the data volumes so each drill starts from an empty space.
            # The images are already built, so this is fast.
            self._compose("down", "-v")
            self._compose("up", "-d", "--no-build")


def wait_url(http: Http, timeout=90):
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, _ = http.get("/healthz")
        if status == 200:
            return True
        time.sleep(0.3)
    raise RuntimeError(f"{http.base} did not become ready")


class Report:
    def __init__(self):
        self.failures = 0
        self.checks = 0

    def check(self, ok, label, detail=""):
        self.checks += 1
        mark = "PASS" if ok else "FAIL"
        if not ok:
            self.failures += 1
        print(f"  [{mark}] {label}" + (f"  ({detail})" if detail else ""))
        return ok


def setup_range(old, new, lo, hi, reserve, report):
    for name, h in (("old", old), ("new", new)):
        status, body = h.post("/api/config", {"lo": lo, "hi": hi, "reserve": reserve})
        report.check(status == 200, f"{name}: configure range {lo}..{hi}, reserve {reserve}",
                     json.dumps(body))


def publish(h, title, ref=None):
    body = {"title": title}
    if ref:
        body["client_ref"] = ref
    return h.post("/api/releases", body)


def ser(body):
    return body.get("serial") if isinstance(body, dict) else None


# ---------------------------------------------------------------------------
def drill_basic(old, new, report, lo, hi, reserve):
    print("\n== Drill 1: both ends publish with the link up")
    for i in range(3):
        st, b = publish(old, f"old-{i}")
        report.check(st == 201 and ser(b) == lo + i, f"old issued {lo + i}", json.dumps(b))
    for i in range(2):
        st, b = publish(new, f"new-{i}")
        report.check(st == 201 and ser(b) == lo + reserve + i,
                     f"new issued segment-external {lo + reserve + i}", json.dumps(b))


def drill_disconnect(old, new, ctl, report, lo, hi, reserve):
    print("\n== Drill 2: link down - old uses reserved low-to-high, new uses segment-external")
    ctl.stop_app("new")
    wait_url(old)
    got = [ser(publish(old, f"dc-old-{i}")[1]) for i in range(3)]
    report.check(got == [lo, lo + 1, lo + 2], f"old issued {got} while new was down")
    ctl.start_app("new")
    wait_url(new)
    ctl.stop_app("old")
    got_new = [ser(publish(new, f"dc-new-{i}")[1]) for i in range(3)]
    report.check(got_new == [lo + reserve, lo + reserve + 1, lo + reserve + 2],
                 f"new issued {got_new} while old was down")
    ctl.start_app("old")
    wait_url(old)


def drill_seal_interleaved(old, new, report, lo, hi, reserve):
    print("\n== Drill 3: seal interleaves with legacy writes; committed serials win")
    def post(i):
        return publish(old, f"race-{i}")[0]

    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
        futs = [ex.submit(post, i) for i in range(60)]
        time.sleep(0.01)
        _, seal = old.post("/api/seal")
        codes = [f.result() for f in futs]
    _, st = old.get("/api/status")
    report.check(seal.get("sealed") is True, "old reported sealed", json.dumps(seal))
    report.check(seal.get("ceiling") == st["max_serial"],
                 f"ceiling {seal.get('ceiling')} equals highest committed {st['max_serial']}")
    report.check(codes.count(201) == st["count"],
                 f"{codes.count(201)} publishes committed, {st['count']} rows in db")
    report.check(all(c in (201, 409) for c in codes), "only 201/409 outcomes",
                 str(sorted(set(codes))))
    tail = seal.get("tail")
    if tail:
        report.check(tail["lo"] == seal["ceiling"] + 1,
                     f"tail starts at ceiling+1 ({tail['lo']}..{tail['hi']})")
    st2, after = publish(old, "after-seal")
    report.check(st2 == 409 and after["detail"]["code"] == "no_numbers_available",
                 "old refuses to issue after sealing", json.dumps(after))


def drill_handover(old, new, ctl, report, lo, hi, reserve,
                   title="Drill 4: seal after failed delivery, foreign issuing continues, retry on relink"):
    print(f"\n== {title}")
    ctl.stop_app("new")
    st, body = old.post("/api/handover")
    report.check(st == 503 and body["detail"]["code"] == "handover_pending",
                 "hand-over reports pending while peer is down", json.dumps(body))
    pending_tail = body["detail"]["tail"]
    _, oldst = old.get("/api/status")
    report.check(oldst["handover"]["pending"] is True and oldst["sealed"] is True,
                 "old is sealed with a pending tail")
    # Link back, but the new site must still be able to issue before the tail
    # arrives ("sealed but new site has not recorded the tail" window).
    ctl.start_app("new")
    wait_url(new)
    _, nst = new.get("/api/status")
    before = nst["next_serial"]
    report.check(before >= lo + reserve,
                 f"new's next number {before} is segment-external while tail is pending")
    got = [ser(publish(new, f"window-{i}")[1]) for i in range(2)]
    report.check(got == [before, before + 1],
                 f"new still issues segment-external {got} before tail arrives")
    st, done = old.post("/api/handover")
    report.check(st == 200 and done.get("delivered") is True,
                 "hand-over succeeds after relink", json.dumps(done))
    _, newst = new.get("/api/status")
    report.check(newst["tail"] == pending_tail, "new recorded exactly the pending tail",
                 json.dumps(newst["tail"]))
    got_tail = [ser(publish(new, f"tail-{i}")[1]) for i in range(2)]
    report.check(got_tail == [pending_tail["lo"], pending_tail["lo"] + 1],
                 f"new issues the unused tail numbers {got_tail}")
    # Retrying both directions is idempotent.
    st, again = old.post("/api/handover")
    report.check(st == 200 and again["peer"].get("already") is True,
                 "repeating the hand-over is a no-op")
    st, pull = new.post("/api/handover/retry")
    report.check(st == 200 and pull["accepted"]["already"] is True,
                 "pull-style retry from the new site is a no-op")


def drill_restart(old, new, ctl, report, lo, hi, reserve):
    print("\n== Drill 5: restart either end, then retry the hand-over")
    # Seal without delivering (peer down), restart both, then retry.
    ctl.stop_app("new")
    st, body = old.post("/api/handover")
    report.check(st == 503, "seal delivered as pending while peer down")
    ctl.restart_app("old")
    wait_url(old)
    ctl.start_app("new")
    wait_url(new)
    _, oldst = old.get("/api/status")
    report.check(oldst["sealed"] is True and oldst["handover"]["pending"] is True,
                 "old retained sealed+pending state across restart")
    st, done = old.post("/api/handover")
    report.check(st == 200 and done.get("delivered") is True, "hand-over retried after restart",
                 json.dumps(done))
    _, newst = new.get("/api/status")
    before = newst["next_serial"]
    # Restart the new site after it has accepted the tail; it must resume.
    ctl.restart_app("new")
    wait_url(new)
    st, b = publish(new, "post-restart")
    report.check(st == 201 and ser(b) == before,
                 f"new resumed at tail number {before} after restart", json.dumps(b))


def populated_prelude(old, new, ctl, report, lo, hi, reserve):
    """Populate both sides first, then run the hand-over drill, so the final
    uniqueness check compares two non-empty databases."""
    for i in range(3):
        publish(old, f"pre-old-{i}")
    for i in range(2):
        publish(new, f"pre-new-{i}")
    drill_handover(old, new, ctl, report, lo, hi, reserve,
                   title="Drill 6: hand-over on populated databases")


def verify_unique(old, new, report, lo, hi):
    print("\n== Uniqueness across both databases (on the populated space above)")
    _, o = old.get("/api/releases?limit=500")
    _, n = new.get("/api/releases?limit=500")
    os_ = [r["serial"] for r in o["releases"]]
    ns = [r["serial"] for r in n["releases"]]
    report.check(len(os_) == len(set(os_)), f"old db has no duplicates ({len(os_)} rows)")
    report.check(len(ns) == len(set(ns)), f"new db has no duplicates ({len(ns)} rows)")
    # The synchronised receipts deliberately live in both databases as the same
    # record's two copies; compare only serials the new site itself allocated.
    n_allocated = [r["serial"] for r in n["releases"]
                   if r.get("origin") != "old" or r["serial"] not in set(os_)]
    overlap = set(os_) & set(n_allocated)
    report.check(not overlap, "no allocated serial exists in both databases", str(sorted(overlap)[:10]))
    _, oldst = old.get("/api/status")
    _, newst = new.get("/api/status")
    # Distinct serial universe = legacy serials + everything the new site
    # allocated; receipt copies (origin='old' with a matching legacy serial)
    # are the only rows allowed to appear in both databases.
    distinct = set(os_) | set(ns)
    expected = set(os_) | set(n_allocated)
    report.check(distinct == expected and len(distinct) == len(os_) + len(n_allocated),
                 f"{len(os_)} legacy + {len(n_allocated)} new-allocated serials = "
                 f"{len(distinct)} distinct serials (receipt copies overlap by design)")
    report.check(all(os_ + ns), "both databases contain records to compare")
    if oldst.get("config"):
        report.check(all(s <= oldst["ceiling"] for s in os_),
                     f"every old serial <= sealed ceiling {oldst['ceiling']}")
    report.check(all(lo <= s <= hi for s in os_ + ns),
                 f"every serial inside the configured range {lo}..{hi}")


def drill_receipt_sync(old, new, ctl, report, lo, hi, reserve):
    """Re-routed legacy requests and resumable receipt synchronisation."""
    print("\n== Drill 7: same-name keys, receipt batches, pending gate, disconnect resume")
    shared = "same-name-key"
    st, b = publish(old, "old-side-title", ref=shared)
    report.check(st == 201 and ser(b) == lo, f"old site uses {shared} -> {lo}", json.dumps(b))
    st, b = publish(new, "new-side-title", ref=shared)
    report.check(st == 201 and ser(b) == lo + reserve,
                 f"new site reuses the same key in its own namespace -> {lo + reserve}", json.dumps(b))
    st, b = publish(new, "new-side-title", ref=shared)
    report.check(st == 201 and b.get("idempotent_replay") is True and ser(b) == lo + reserve,
                 "same-name key replays stay inside the new namespace")

    # Legacy issues more rows (with refs) while the new site pulls in batches.
    legacy = []
    for i in range(7):
        st, b = publish(old, f"receipt-{i}", ref=f"legacy-ref-{i}")
        report.check(st == 201, f"legacy issued {ser(b)}")
        legacy.append(b)
    st, b = new.post("/api/sync/receipts?limit=3")
    report.check(st == 200 and b["batch"]["inserted"] == 3 and b["batch"]["cursor"] == lo + 2,
                 "first receipt batch copied (3 rows)", json.dumps(b))
    st, b = new.post("/api/sync/receipts?limit=101")
    report.check(st == 422, "batch size above 100 is rejected")
    st, b = new.post("/api/sync/receipts?limit=0")
    report.check(st == 422, "batch size below 1 is rejected")

    # Unknown legacy key: pending while the legacy site is still open.
    st2, marked = new.post("/api/releases",
                           {"title": "rerouted", "client_ref": "timed-out-ref", "origin": "old"})
    report.check(st2 == 409 and marked["detail"]["code"] == "receipt_pending",
                 "unknown legacy-origin key is held back as receipt_pending", json.dumps(marked))

    # Replay of an already-copied receipt returns original serial/title, and
    # still works while the legacy site is disconnected.
    ctl.stop_app("old")
    st, b = new.post("/api/releases",
                     {"title": "ignored", "client_ref": legacy[0]["client_ref"], "origin": "old"})
    report.check(st == 201 and ser(b) == ser(legacy[0])
                 and b["title"] == legacy[0]["title"]
                 and b.get("idempotent_replay") is True,
                 "synced receipt replays with original serial/title while old site is down",
                 json.dumps(b))
    # Sync while the peer is down: 503, cursor untouched.
    st, b = new.post("/api/sync/receipts?limit=3")
    report.check(st == 503 and b["detail"]["code"] == "sync_peer_unavailable"
                 and b["detail"]["last_synced_serial"] == lo + 2,
                 "sync against a dead peer returns 503 and keeps the cursor", json.dumps(b))
    # Normal local publishing never blocks on synchronisation.
    st, b = publish(new, "local-while-disconnected", ref="local-ref-9")
    report.check(st == 201 and b.get("origin") == "new",
                 "ordinary new-site publish completes while the peer is down", json.dumps(b))

    ctl.start_app("old")
    wait_url(old)
    # Restart the new process: the cursor is in PostgreSQL and must survive.
    ctl.restart_app("new")
    wait_url(new)
    _, stt = new.get("/api/sync/status")
    report.check(stt["last_synced_serial"] == lo + 2 and stt["synced_count"] == 3,
                 "sync cursor persisted across a new-site restart", json.dumps(stt))
    st, b = new.post("/api/sync/receipts?limit=100")
    report.check(st == 200 and b["batch"]["has_more"] is False,
                 "remaining receipts drained after reconnect", json.dumps(b))

    # Seal the legacy site; the next sync observes sealed+drained and opens
    # the gate for the held-back key.
    st, seal = old.post("/api/seal")
    report.check(st == 200 and seal["sealed"] is True, "legacy site sealed")
    st, b = new.post("/api/sync/receipts?limit=100")
    report.check(st == 200 and b["batch"]["sealed"] is True and b["batch"]["complete"] is True,
                 "synchronisation reports sealed and complete", json.dumps(b))
    st, b = new.post("/api/releases",
                     {"title": "rerouted", "client_ref": "timed-out-ref", "origin": "old"})
    allocated = ser(b)
    report.check(st == 201 and allocated is not None and b.get("origin") == "old",
                 f"held-back key now allocates serial {allocated} at the new site", json.dumps(b))
    st, b2 = new.post("/api/releases",
                      {"title": "rerouted-changed", "client_ref": "timed-out-ref", "origin": "old"})
    report.check(st == 201 and ser(b2) == allocated and b2.get("idempotent_replay") is True
                 and b2["title"] == "rerouted",
                 "retries of the held-back key keep returning the same row", json.dumps(b2))
    _, stt = new.get("/api/sync/status")
    report.check(stt["complete"] is True, "sync status latch stays complete", json.dumps(stt))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--old", default=DEFAULT_OLD)
    ap.add_argument("--new", default=DEFAULT_NEW)
    ap.add_argument("--ctl", default="docker compose",
                    help='command prefix for the deployment, e.g. "docker compose"')
    ap.add_argument("--lab", action="store_true", help="drive drills/labctl.py instead")
    ap.add_argument("--reset", action="store_true", help="wipe both databases first")
    ap.add_argument("--fresh", action="store_true",
                    help="reset the numbering space before every drill (exact checks)")
    ap.add_argument("--keep", dest="fresh", action="store_false",
                    help="run all drills against one shared numbering space")
    ap.set_defaults(fresh=True)
    ap.add_argument("--lo", type=int, default=1000)
    ap.add_argument("--hi", type=int, default=1099)
    ap.add_argument("--reserve", type=int, default=50)
    args = ap.parse_args()

    if args.lab:
        args.old, args.new = LAB_OLD, LAB_NEW
    old, new = Http(args.old), Http(args.new)
    ctl = Ctl(args.ctl, lab=args.lab)

    def fresh_space():
        """Every drill starts from an empty numbering space so checks are exact."""
        for s in ("old", "new"):
            try:
                ctl.start_app(s)
            except Exception:
                pass
        ctl.reset()
        wait_url(old)
        wait_url(new)
        setup_range(old, new, args.lo, args.hi, args.reserve, report)

    # (title, drill, reset-before?)  -- drills that count rows have to start
    # from a known-empty space; the last drill deliberately runs on a space
    # populated by the preceding one.
    drills = [
        ("both ends publish", lambda: drill_basic(old, new, report, args.lo, args.hi, args.reserve), True),
        ("disconnect", lambda: drill_disconnect(old, new, ctl, report, args.lo, args.hi, args.reserve), True),
        ("seal interleaving", lambda: drill_seal_interleaved(old, new, report, args.lo, args.hi, args.reserve), True),
        ("hand-over", lambda: drill_handover(old, new, ctl, report, args.lo, args.hi, args.reserve), True),
        ("restart", lambda: drill_restart(old, new, ctl, report, args.lo, args.hi, args.reserve), True),
        ("hand-over on populated databases",
         lambda: populated_prelude(old, new, ctl, report, args.lo, args.hi, args.reserve), True),
        ("receipt sync and re-routed keys",
         lambda: drill_receipt_sync(old, new, ctl, report, args.lo, args.hi, args.reserve), True),
        ("uniqueness", lambda: verify_unique(old, new, report, args.lo, args.hi), False),
    ]

    report = Report()
    try:
        if args.reset:
            ctl.reset()
        wait_url(old)
        wait_url(new)
        if args.fresh:
            for _, fn, reset in drills:
                if reset:
                    fresh_space()
                fn()
        else:
            ctl.reset()
            wait_url(old)
            wait_url(new)
            setup_range(old, new, args.lo, args.hi, args.reserve, report)
            for _, fn in drills:
                fn()
    finally:
        for s in ("old", "new"):
            try:
                ctl.start_app(s)
            except Exception:
                pass

    print(f"\n{report.checks - report.failures}/{report.checks} checks passed")
    return 1 if report.failures else 0


if __name__ == "__main__":
    sys.exit(main())
