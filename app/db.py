"""Database layer: SQLAlchemy core, schema bootstrap and the numbering primitives.

Two independent PostgreSQL databases are involved (one per site).  Each row in
``allocation`` records one published serial number together with the site that
issued it; the *same* serial number may never exist twice inside a single
database (enforced by the primary key), and cross-site duplication is made
impossible by the range protocol described in app/numbering.py.

Connection info comes from DATABASE_URL.  All state lives in PostgreSQL so that
either FastAPI instance can be killed and restarted without losing anything.
"""
from __future__ import annotations

import os
import time
from contextlib import contextmanager

from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    func,
    select,
    text,
)
from sqlalchemy.exc import DBAPIError, OperationalError

metadata = MetaData()

# One row per published sample release record.  ``serial`` is the allocated
# number; it is the primary key, so a site can never publish the same number
# twice and any replayed insert is rejected.  ``client_ref`` is an optional
# caller-supplied idempotency key.  ``origin`` separates the two idempotency
# namespaces: ``new`` for records created locally on this (new) site, ``old``
# for receipts copied over from the legacy site and for numbers allocated here
# on behalf of a request explicitly marked as re-routed from the legacy site.
# The same client_ref may therefore legitimately exist twice on the new site,
# once per origin, while it stays unique *within* an origin.
releases = Table(
    "releases",
    metadata,
    Column("serial", BigInteger, primary_key=True),
    Column("site", String(16), nullable=False),
    Column("title", Text, nullable=False),
    Column("client_ref", String(128), nullable=True),
    Column("origin", String(8), nullable=False, server_default="new"),
    Column("created_at", DateTime(timezone=True), server_default=func.now(), nullable=False),
    Index("uq_releases_origin_ref", "origin", "client_ref", unique=True),
)

# Single-row-per-key key/value state (range config, hand-over bookkeeping).
state = Table(
    "state",
    metadata,
    Column("key", String(64), primary_key=True),
    Column("value", Text, nullable=True),
    Column("updated_at", DateTime(timezone=True), server_default=func.now(), nullable=False),
)

# Append-only journal of every state transition that matters for the drills
# (range configured, block closed, tail handed over, hand-over retried...).
events = Table(
    "events",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("at", DateTime(timezone=True), server_default=func.now(), nullable=False),
    Column("site", String(16), nullable=False),
    Column("kind", String(48), nullable=False),
    Column("detail", Text, nullable=True),
)

DEFAULT_DATABASE_URL = "postgresql+psycopg://postgres@127.0.0.1:5432/gsns"


def make_engine(database_url: str | None = None):
    """Build a pooled engine for one site's database."""
    return create_engine(
        database_url or os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL),
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=10,
        future=True,
    )


def init_schema(engine, retries: int = 90) -> None:
    """Create tables, retrying while PostgreSQL is still coming up.

    A database created by an earlier version of this service already contains
    ``releases`` with a single-column unique constraint on ``client_ref`` and
    no ``origin`` column.  ``create_all`` never alters existing tables, so the
    upgrade is applied explicitly and idempotently:

    * add ``origin`` (defaulting to the local namespace ``new``), then
      re-classify pre-upgrade rows on the legacy site as ``old``;
    * drop the old single-column unique constraint and create the composite
      ``(origin, client_ref)`` unique index, which keeps same-name keys valid
      separately for the two origins while preserving idempotency within one.
    """
    last = None
    for _ in range(retries):
        try:
            metadata.create_all(engine)
            with engine.begin() as conn:
                _migrate_releases(conn)
            return
        except (OperationalError, DBAPIError) as exc:  # pragma: no cover - startup race
            last = exc
            time.sleep(0.5)
    raise RuntimeError(f"could not initialise schema: {last}")


def _migrate_releases(conn) -> None:
    """Idempotent upgrade of a pre-origin ``releases`` table."""
    columns = {
        r[0]
        for r in conn.execute(
            text("SELECT column_name FROM information_schema.columns WHERE table_name = 'releases'")
        )
    }
    if "origin" not in columns:
        conn.execute(text("ALTER TABLE releases ADD COLUMN origin VARCHAR(8) NOT NULL DEFAULT 'new'"))
        # Rows issued by the pre-upgrade legacy instance belong to the legacy
        # idempotency namespace, so they answer origin=old replays correctly.
        if os.environ.get("ROLE") == "old":
            conn.execute(text("UPDATE releases SET origin = 'old' WHERE origin = 'new'"))

    indexes = {r[0] for r in conn.execute(text("SELECT indexname FROM pg_indexes WHERE tablename = 'releases'"))}
    if "uq_releases_origin_ref" not in indexes:
        conn.execute(
            text(
                "CREATE UNIQUE INDEX IF NOT EXISTS uq_releases_origin_ref "
                "ON releases (origin, client_ref)"
            )
        )
    # The SQLAlchemy-generated single-column unique constraint from older
    # deployments (named releases_client_ref_key on PostgreSQL) must go: it
    # would otherwise forbid the same client_ref under two origins.
    constraints = {
        r[0]
        for r in conn.execute(
            text(
                "SELECT conname FROM pg_constraint WHERE conrelid = 'releases'::regclass "
                "AND contype = 'u'"
            )
        )
    }
    if "releases_client_ref_key" in constraints:
        conn.execute(text("ALTER TABLE releases DROP CONSTRAINT releases_client_ref_key"))


@contextmanager
def read_tx(engine):
    """Read-only connection (autocommit-style, one transaction)."""
    with engine.begin() as conn:
        yield conn


@contextmanager
def mutation_tx(engine):
    """READ COMMITTED transaction; the numbering advisory lock provides serialization.

    Every mutation begins by taking ``pg_advisory_xact_lock`` (see
    ``numbering._lock``), so all publish/seal/hand-over transactions on one
    database execute one at a time.  READ COMMITTED is sufficient and avoids
    the SSI snapshot-abort storms a SERIALIZABLE setting would produce under
    load; the primary key on ``releases.serial`` is the last-resort backstop if
    the lock were ever bypassed.
    """
    with engine.begin() as conn:
        yield conn


SERIALIZATION_ERRNOS = {"40001", "40P01"}


def is_retryable(exc: BaseException) -> bool:
    """True for PostgreSQL serialization/deadlock failures."""
    orig = getattr(exc, "orig", exc)
    sqlstate = getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None)
    if sqlstate in SERIALIZATION_ERRNOS:
        return True
    return False


def get_state(conn, key: str) -> str | None:
    row = conn.execute(select(state.c.value).where(state.c.key == key)).first()
    return None if row is None else row[0]


def put_state(conn, key: str, value: str | None) -> None:
    conn.execute(
        text(
            """
            INSERT INTO state (key, value, updated_at) VALUES (:k, :v, now())
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()
            """
        ),
        {"k": key, "v": value},
    )


def log_event(conn, site: str, kind: str, detail: str | None = None) -> None:
    conn.execute(events.insert().values(site=site, kind=kind, detail=detail))


def list_releases(conn, site: str | None = None, limit: int = 200):
    q = select(
        releases.c.serial,
        releases.c.site,
        releases.c.title,
        releases.c.client_ref,
        releases.c.origin,
        releases.c.created_at,
    )
    if site:
        q = q.where(releases.c.site == site)
    q = q.order_by(releases.c.serial.desc()).limit(limit)
    return [
        {
            "serial": r[0],
            "site": r[1],
            "title": r[2],
            "client_ref": r[3],
            "origin": r[4],
            "created_at": r[5].isoformat(),
        }
        for r in conn.execute(q)
    ]


def list_events(conn, limit: int = 200):
    q = select(events.c.at, events.c.site, events.c.kind, events.c.detail).order_by(
        events.c.id.desc()
    ).limit(limit)
    return [
        {"at": r[0].isoformat(), "site": r[1], "kind": r[2], "detail": r[3]}
        for r in conn.execute(q)
    ]


def insert_release(conn, serial: int, site: str, title: str, client_ref: str | None = None,
                   origin: str = "new") -> None:
    conn.execute(
        releases.insert().values(
            serial=serial, site=site, title=title, client_ref=client_ref, origin=origin
        )
    )


def get_release(conn, serial: int):
    row = conn.execute(
        select(
            releases.c.serial,
            releases.c.site,
            releases.c.title,
            releases.c.client_ref,
            releases.c.origin,
            releases.c.created_at,
        )
        .where(releases.c.serial == serial)
    ).first()
    if row is None:
        return None
    return {
        "serial": row[0],
        "site": row[1],
        "title": row[2],
        "client_ref": row[3],
        "origin": row[4],
        "created_at": row[5].isoformat(),
    }
