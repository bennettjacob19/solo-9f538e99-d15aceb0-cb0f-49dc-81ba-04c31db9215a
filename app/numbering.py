"""Serial-number range protocol shared by the two site instances.

Numbering space
---------------
An operator configures a gross range ``[lo, hi]`` and a contiguous *reserved
prefix* ``[lo, lo + reserve - 1]`` for the legacy (old) database.  The prefix is
issued by the old site only, in ascending order, until that range is sealed.
Everything above the prefix is the *foreign* range and is owned by the new
site; the new site can issue it at any time, including while the two sites are
disconnected.

Sealing and hand-over
---------------------
When the operator seals the legacy range, the old site computes

    ceiling = max(serial) actually committed in its own database, inside the
              reserved prefix (or ``lo - 1`` if it never issued anything)

and sets a flag that permanently stops it from issuing.  The still-unused tail
``[ceiling + 1, reserve_end]`` is then handed to the new site.  The new site
validates that the tail starts exactly above the old site's committed ceiling,
lies inside the reserved prefix, and does not collide with anything it has
already issued, then records it.  From then on the new site issues the lowest
unused number from ``tail ∪ foreign``.

Why this is safe
----------------
1. Every mutation on a database first takes ``pg_advisory_xact_lock`` on a
   constant key.  Because each site has its own database, this serializes all
   publish/seal/hand-over operations *within* a site, and nothing more.  In
   particular a seal and a legacy publish cannot interleave: either the publish
   commits first and is included in ``ceiling``, or the seal commits first and
   the waiting publish observes ``sealed = 1`` and is rejected.  That is the
   required "numbers committed at seal time prevail; after sealing the old site
   stops issuing" rule.
2. ``releases.serial`` is the primary key in each database, so even a replay
   can never insert the same number twice locally.
3. The two sites issue from disjoint sets of numbers: the old site only from
   ``[lo, ceiling]``, the new site only from ``[ceiling + 1, hi]`` (tail plus
   foreign).  Therefore a number can exist in at most one database.
4. Sealing and tail acceptance are idempotent.  Repeating either after a
   restart/crash returns the same recorded result; a different tail is
   rejected rather than overwriting the first.

All state lives in PostgreSQL, so an instance can be killed at any point and
the operation can be retried after it comes back.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from . import db

# One constant key per database.  Advisory locks are scoped to the database, so
# the old and new sites never contend with each other.
MUTATION_LOCK_KEY = 0x47534E53  # "GSNS"

K_LO = "range_lo"
K_HI = "range_hi"
K_RESERVE = "reserve"
K_SEALED = "sealed"
K_CEILING = "ceiling"
K_TAIL = "tail"
K_TAIL_ACK = "tail_ack"
K_CONFIGURED_BY = "configured_by"
K_PEER_SEALED = "peer_sealed"       # new site: legacy peer confirmed sealed
K_NOTICE_DELIVERED = "seal_notice_delivered"  # old site: seal-only notice reached peer


class NumberingError(Exception):
    code = "numbering_error"
    http_status = 409


class NotConfigured(NumberingError):
    code = "not_configured"


class RangeConfig(NumberingError):
    code = "invalid_range"
    http_status = 400


class Conflict(NumberingError):
    code = "conflict"


class NoNumbersAvailable(NumberingError):
    code = "no_numbers_available"


class PeerUnavailable(NumberingError):
    code = "peer_unavailable"
    http_status = 503


@dataclass(frozen=True)
class Config:
    lo: int
    hi: int
    reserve: int

    @property
    def reserve_end(self) -> int:
        return self.lo + self.reserve - 1

    @property
    def foreign_lo(self) -> int:
        return self.reserve_end + 1

    def as_dict(self) -> dict:
        d = asdict(self)
        d["reserve_end"] = self.reserve_end
        d["foreign_lo"] = self.foreign_lo
        return d


def _int(value):
    return None if value is None else int(value)


def _json(value):
    return None if value is None else json.loads(value)


def _lock(conn) -> None:
    """Serialize every numbering mutation on this database."""
    conn.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": MUTATION_LOCK_KEY})


def load_config(conn) -> Config | None:
    lo = _int(db.get_state(conn, K_LO))
    hi = _int(db.get_state(conn, K_HI))
    reserve = _int(db.get_state(conn, K_RESERVE))
    if lo is None or hi is None or reserve is None:
        return None
    return Config(lo=lo, hi=hi, reserve=reserve)


def require_config(conn) -> Config:
    cfg = load_config(conn)
    if cfg is None:
        raise NotConfigured("number range is not configured; set it through /docs first")
    return cfg


def configure(conn, lo: int, hi: int, reserve: int, *, site: str) -> dict:
    """Set the gross range and the legacy prefix.

    Caller must hold the mutation lock and a transaction.  Idempotent for an
    identical configuration.  Changing the layout later is refused (it would
    invalidate numbers that were already issued).
    """
    if lo < 0 or hi < lo:
        raise RangeConfig("need 0 <= lo <= hi")
    if reserve < 0 or reserve > hi - lo + 1:
        raise RangeConfig("reserve must fit inside [lo, hi]")

    existing = load_config(conn)
    if existing is not None:
        if (existing.lo, existing.hi, existing.reserve) == (lo, hi, reserve):
            return {"config": existing.as_dict(), "already": True}
        raise Conflict(
            f"range is already configured as {existing.lo}..{existing.hi} "
            f"with reserve {existing.reserve}; reset the databases to change it"
        )

    used = conn.execute(text("SELECT count(*) FROM releases")).scalar_one()
    if used:
        raise Conflict("cannot configure the range after records were published")

    db.put_state(conn, K_LO, str(lo))
    db.put_state(conn, K_HI, str(hi))
    db.put_state(conn, K_RESERVE, str(reserve))
    db.put_state(conn, K_SEALED, "0")
    # Before a seal the recorded ceiling is "nothing committed yet"; the old
    # site may still issue the whole prefix.  The real ceiling is computed from
    # committed data at seal time.
    db.put_state(conn, K_CEILING, str(lo - 1))
    db.put_state(conn, K_TAIL, None)
    db.put_state(conn, K_TAIL_ACK, None)
    db.put_state(conn, K_PEER_SEALED, None)
    db.put_state(conn, K_NOTICE_DELIVERED, None)
    db.put_state(conn, K_CONFIGURED_BY, site)
    cfg = Config(lo=lo, hi=hi, reserve=reserve)
    db.log_event(conn, site, "configure", json.dumps(cfg.as_dict()))
    return {"config": cfg.as_dict(), "already": False}


def _lowest_unused(conn, lo: int, hi: int) -> int | None:
    """Lowest number in [lo, hi] absent from this database.

    This database issues from exactly one contiguous active window at a time
    (the open legacy prefix, the handed-over tail, or the foreign range), and
    numbers inside the window are issued in ascending order without gaps.
    Therefore the lowest unused number is simply ``max(serial within the
    window) + 1``, or ``lo`` when the window has not been used yet.  The
    primary key on ``releases.serial`` still guarantees no duplicate, and the
    advisory lock serialises concurrent allocators, so this is exact.  It also
    keeps allocation O(log n) regardless of how large [lo, hi] is.
    """
    if hi < lo:
        return None
    top = conn.execute(
        text("SELECT max(serial) FROM releases WHERE serial BETWEEN :lo AND :hi"),
        {"lo": lo, "hi": hi},
    ).scalar_one()
    if top is None:
        return lo
    nxt = int(top) + 1
    return nxt if nxt <= hi else None


def _tail(conn) -> dict | None:
    return _json(db.get_state(conn, K_TAIL))


def _tail_ack(conn) -> dict | None:
    return _json(db.get_state(conn, K_TAIL_ACK))


def _next_for_control(conn, cfg: Config, sealed: bool) -> int | None:
    if sealed or cfg.reserve == 0:
        return None
    # While open, the legacy site may use the whole reserved prefix.  The
    # recorded ceiling only becomes binding at seal time.
    return _lowest_unused(conn, cfg.lo, cfg.reserve_end)


def _next_for_new(conn, cfg: Config, tail: dict | None) -> int | None:
    if tail is not None:
        n = _lowest_unused(conn, int(tail["lo"]), int(tail["hi"]))
        if n is not None:
            return n
    return _lowest_unused(conn, cfg.foreign_lo, cfg.hi)


@dataclass(frozen=True)
class SealResult:
    already: bool
    ceiling: int
    tail: dict | None

    def as_dict(self) -> dict:
        return asdict(self)


def seal_legacy(conn, cfg: Config, *, site: str, control: bool) -> SealResult:
    """Seal the legacy prefix at what this database has actually committed.

    Caller holds the mutation lock and a transaction.  The ceiling is derived
    from *committed data* (``max(serial)``), never from a client-side counter,
    which is what makes interleaving with legacy inserts well-defined.
    """
    if not control:
        raise Conflict("only the legacy/control site may seal its own range")

    stored_ceiling = _int(db.get_state(conn, K_CEILING))
    if db.get_state(conn, K_SEALED) == "1":
        return SealResult(
            already=True,
            ceiling=stored_ceiling if stored_ceiling is not None else cfg.reserve_end,
            tail=_tail(conn),
        )

    max_committed = conn.execute(
        text("SELECT max(serial) FROM releases WHERE serial BETWEEN :lo AND :hi"),
        {"lo": cfg.lo, "hi": cfg.reserve_end},
    ).scalar_one()

    ceiling = (cfg.lo - 1) if max_committed is None else int(max_committed)
    # Defensive: the ceiling may never move below a previously recorded value
    # (only meaningful for a retried seal; the initial value is lo - 1).
    if stored_ceiling is not None and stored_ceiling > cfg.lo - 1:
        ceiling = max(ceiling, stored_ceiling)

    tail = None
    if cfg.reserve and ceiling < cfg.reserve_end:
        tail = {"lo": ceiling + 1, "hi": cfg.reserve_end, "ceiling": ceiling}

    db.put_state(conn, K_SEALED, "1")
    db.put_state(conn, K_CEILING, str(ceiling))
    db.put_state(conn, K_TAIL, None if tail is None else json.dumps(tail))
    db.log_event(
        conn,
        site,
        "seal_legacy",
        json.dumps(
            {
                "ceiling": ceiling,
                "reserve_end": cfg.reserve_end,
                "tail": tail,
                "max_committed": None if max_committed is None else int(max_committed),
            }
        ),
    )
    return SealResult(already=False, ceiling=ceiling, tail=tail)


def apply_tail(conn, cfg: Config, payload: dict, *, site: str, control: bool) -> dict:
    """Accept the tail handed over by the legacy site (idempotent).

    Validations make a corrupted or stale hand-over a hard error instead of a
    silent overlap:

    * tail is non-empty, inside the reserved prefix, and starts at ceiling + 1;
    * this database has not already issued a number inside the tail;
    * no different tail has been accepted before.
    """
    if control:
        raise Conflict("the legacy/control site does not accept a tail")
    lo = payload.get("lo")
    hi = payload.get("hi")
    ceiling = payload.get("ceiling")
    if not isinstance(lo, int) or not isinstance(hi, int) or not isinstance(ceiling, int):
        raise RangeConfig("tail must be {lo:int, hi:int, ceiling:int}")
    if lo > hi:
        raise RangeConfig("tail needs lo <= hi")
    if ceiling != lo - 1:
        raise RangeConfig("tail must start immediately above the sealed ceiling")
    if lo < cfg.lo or hi > cfg.reserve_end:
        raise RangeConfig(
            f"tail {lo}..{hi} must lie inside the reserved prefix {cfg.lo}..{cfg.reserve_end}"
        )

    peer_cfg = payload.get("config")
    if peer_cfg is not None:
        expected = {"lo": cfg.lo, "hi": cfg.hi, "reserve": cfg.reserve}
        got = {k: peer_cfg.get(k) for k in ("lo", "hi", "reserve")}
        if got != expected:
            raise Conflict(
                f"range mismatch: legacy site is configured {got}, this site is {expected}; "
                "enter the same range at both ends before handing over"
            )

    wanted = {"lo": lo, "hi": hi, "ceiling": ceiling}
    # Receiving a tail is itself proof the legacy site sealed.
    db.put_state(conn, K_PEER_SEALED, "1")
    existing = _tail(conn)
    if existing is not None:
        # Idempotent replay comes *before* the overlap check: after this site
        # has already issued numbers from the tail, a retried hand-over must
        # still succeed as a no-op.
        if existing == wanted:
            return {"accepted": True, "tail": existing, "already": True}
        raise Conflict(f"a different tail {existing} was already accepted")

    overlap = conn.execute(
        text("SELECT count(*) FROM releases WHERE serial BETWEEN :lo AND :hi"),
        {"lo": lo, "hi": hi},
    ).scalar_one()
    if overlap:
        raise Conflict(f"tail {lo}..{hi} overlaps {overlap} serial(s) already issued here")
    db.put_state(conn, K_TAIL, json.dumps(wanted))
    db.log_event(conn, site, "tail_accepted", json.dumps(wanted))
    return {"accepted": True, "tail": wanted, "already": False}


def record_notice_delivered(conn, *, site: str, control: bool) -> dict:
    """Old site records that the no-tail seal notice reached the peer."""
    if not control:
        raise Conflict("only the legacy/control site records the seal notice")
    if db.get_state(conn, K_NOTICE_DELIVERED) == "1":
        return {"delivered": True, "already": True}
    db.put_state(conn, K_NOTICE_DELIVERED, "1")
    db.log_event(conn, site, "seal_notice_delivered", None)
    return {"delivered": True, "already": False}


def record_peer_sealed(conn, payload: dict | None, *, site: str, control: bool) -> dict:
    """New site records that the legacy site is sealed (possibly with no tail).

    Needed for the "every reserved number was used" case: there is no tail to
    hand over, but the new site should still know the old site stopped issuing.
    Idempotent.
    """
    if control:
        raise Conflict("only the receiving site records the peer's seal notice")
    payload = payload or {}
    peer_cfg = payload.get("config")
    if peer_cfg is not None:
        cfg = require_config(conn)
        expected = {"lo": cfg.lo, "hi": cfg.hi, "reserve": cfg.reserve}
        got = {k: peer_cfg.get(k) for k in ("lo", "hi", "reserve")}
        if got != expected:
            raise Conflict(
                f"range mismatch: legacy site is configured {got}, this site is {expected}; "
                "enter the same range at both ends before handing over"
            )
    existing = db.get_state(conn, K_PEER_SEALED)
    if existing == "1":
        return {"peer_sealed": True, "already": True}
    db.put_state(conn, K_PEER_SEALED, "1")
    db.log_event(conn, site, "peer_sealed", json.dumps(payload))
    return {"peer_sealed": True, "already": False}


def record_ack(conn, payload: dict, *, site: str, control: bool) -> dict:
    """Legacy site records that the new site confirmed the hand-over (idempotent)."""
    if not control:
        raise Conflict("only the legacy/control site records the acknowledgement")
    existing = _tail_ack(conn)
    if existing is not None:
        if existing == payload:
            return {"ack": existing, "already": True}
        raise Conflict(f"a different tail acknowledgement {existing} is already recorded")
    db.put_state(conn, K_TAIL_ACK, json.dumps(payload))
    db.log_event(conn, site, "tail_acked", json.dumps(payload))
    return {"ack": payload, "already": False}


def publish(conn, cfg: Config, *, site: str, title: str, client_ref: str | None,
            control: bool) -> dict:
    """Allocate and insert exactly one serial (caller holds lock + transaction)."""
    if client_ref:
        existing = conn.execute(
            text("SELECT serial, title FROM releases WHERE client_ref = :ref"),
            {"ref": client_ref},
        ).first()
        if existing is not None:
            return {
                "serial": int(existing[0]),
                "site": site,
                "title": existing[1],
                "client_ref": client_ref,
                "idempotent_replay": True,
            }

    sealed = db.get_state(conn, K_SEALED) == "1"
    if control:
        if sealed:
            raise NoNumbersAvailable("legacy range is sealed; this site issues no more numbers")
        serial = _next_for_control(conn, cfg, sealed)
        if serial is None:
            raise NoNumbersAvailable(
                f"legacy reserved range {cfg.lo}..{cfg.reserve_end} is exhausted"
            )
    else:
        serial = _next_for_new(conn, cfg, _tail(conn))
        if serial is None:
            raise NoNumbersAvailable(f"number range {cfg.lo}..{cfg.hi} is exhausted")

    try:
        db.insert_release(conn, serial, site, title, client_ref)
    except IntegrityError as exc:  # pragma: no cover - PK backstop
        raise Conflict(f"serial {serial} is already committed") from exc
    db.log_event(conn, site, "publish", json.dumps({"serial": serial, "title": title}))
    return {
        "serial": serial,
        "site": site,
        "title": title,
        "client_ref": client_ref,
        "idempotent_replay": False,
    }


def status(conn, *, site: str, control: bool) -> dict:
    cfg = load_config(conn)
    sealed = db.get_state(conn, K_SEALED) == "1"
    # On the new site the local seal flag is not used; "sealed" there means the
    # legacy site has confirmed it sealed (with or without a tail).
    peer_sealed = db.get_state(conn, K_PEER_SEALED) == "1" or (
        not control and _tail(conn) is not None
    )
    if not control:
        sealed = peer_sealed
    ceiling = _int(db.get_state(conn, K_CEILING))
    tail = _tail(conn)
    ack = _tail_ack(conn)
    count = conn.execute(text("SELECT count(*) FROM releases")).scalar_one()
    max_serial = conn.execute(text("SELECT max(serial) FROM releases")).scalar_one()

    if cfg is None:
        next_serial = None
    elif control:
        next_serial = _next_for_control(conn, cfg, sealed)
    else:
        next_serial = _next_for_new(conn, cfg, tail)

    # Hand-over view.  "sealed" on the new site means the peer sealed its
    # prefix and a tail (possibly empty) has reached us.
    ack_match = None if ack is None or tail is None else all(
        ack.get(k) == tail.get(k) for k in ("lo", "hi", "ceiling")
    )
    if control:
        if not sealed:
            handover = {"sealed": False, "complete": False, "pending": False}
        elif tail is None:
            # Nothing to hand over, but the seal-only notice still has to reach
            # the peer; until it does the hand-over is reported as pending.
            delivered = db.get_state(conn, K_NOTICE_DELIVERED) == "1"
            handover = {
                "sealed": True,
                "complete": delivered,
                "pending": not delivered,
            }
        else:
            handover = {
                "sealed": True,
                "complete": bool(ack_match),
                "pending": not bool(ack_match),
            }
    else:
        handover = {
            "sealed": bool(peer_sealed or tail is not None),
            "complete": bool(peer_sealed or tail is not None),
            "pending": False,
        }

    return {
        "site": site,
        "role": "old" if control else "new",
        "config": cfg.as_dict() if cfg else None,
        "sealed": sealed,
        "ceiling": ceiling,
        "tail": tail,
        "tail_ack": ack,
        "peer_sealed": peer_sealed,
        "handover": handover,
        "count": count,
        "max_serial": None if max_serial is None else int(max_serial),
        "next_serial": next_serial,
    }
