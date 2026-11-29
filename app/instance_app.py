"""FastAPI application for one site.

One process per site; the process is fully stateless and all bookkeeping is in
that site's PostgreSQL, so either instance can be killed and restarted freely
(``docker compose restart old`` / ``kill -9`` + start again).

Role selection: ``ROLE=old`` makes this instance the legacy/control site that
owns the reserved prefix; ``ROLE=new`` makes it the receiving site.  The ``/docs``
UI exposes the same operations regardless of role; operations that are invalid
for the role are rejected with a clear 409.

The app factory ``create_app`` takes its database engine and peer URL as
arguments so the test-suite can spin up several fully independent pairs inside
one process.
"""
from __future__ import annotations

import os
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import Body, FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from . import db, numbering
from .ui import render_docs
from .numbering import Conflict, NumberingError, PeerUnavailable

MAX_ATTEMPTS = 6
# Operator-facing batch size bounds for receipt synchronisation (see
# /api/sync/receipts).  Kept small so one batch never holds the local write
# lock for long and a flaky link only loses one small batch of work.
SYNC_MIN_BATCH = 1
SYNC_MAX_BATCH = 100


class CreateRelease(BaseModel):
    title: str = Field(min_length=1, max_length=200)
    client_ref: str | None = Field(default=None, max_length=128)
    # ``old`` marks a request originally sent to the legacy site and re-routed
    # here after a timeout; absent/``new`` means an ordinary local request.
    origin: str | None = Field(default=None, pattern="^(old|new)$")


class ConfigureRange(BaseModel):
    lo: int
    hi: int
    reserve: int = Field(ge=0)


def _client_ref(request: Request, body_ref: str | None) -> str | None:
    return body_ref or request.headers.get("Idempotency-Key")


def _retry(fn, *args, **kwargs):
    """Run a mutation, retrying serialization failures and transient DB loss."""
    last: Exception | None = None
    for attempt in range(MAX_ATTEMPTS):
        try:
            return fn(*args, **kwargs)
        except (OperationalError,) as exc:
            last = exc
            time.sleep(min(0.05 * 2**attempt, 1.0))
        except Exception as exc:  # serialization failures surface as DBAPIError
            if db.is_retryable(exc):
                last = exc
                time.sleep(min(0.02 * 2**attempt, 0.5))
                continue
            raise
    assert last is not None
    raise last


def create_app(
    *,
    role: str,
    engine=None,
    peer_url: str | None = None,
    site_name: str | None = None,
    peer_name: str | None = "peer",
) -> FastAPI:
    if role not in ("old", "new"):
        raise ValueError("role must be 'old' or 'new'")
    site = site_name or role
    control = role == "old"
    eng = engine or db.make_engine()
    peer = peer_url or os.environ.get("PEER_BASE_URL")

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        # Schema bootstrap is done on startup (not at import) so that building
        # the app is side-effect free and works even if PostgreSQL is briefly
        # unavailable; init_schema itself retries for ~45s.
        import anyio

        await anyio.to_thread.run_sync(db.init_schema, eng)
        yield
        eng.dispose()

    app = FastAPI(
        lifespan=lifespan,
        title=f"GSNS serial numbering - {'legacy/old' if control else 'new'} site",
        description=(
            "Cross-datacenter release numbering with a reserved legacy prefix "
            "and a releasable tail. Open /docs for the operator panel; the raw "
            "OpenAPI schema is at /openapi.json and the interactive Swagger UI "
            "at /swagger."
        ),
        docs_url="/swagger",
        redoc_url=None,
        version="1.0.0",
    )
    app.state.engine = eng
    app.state.role = role

    @app.get("/docs", include_in_schema=False, response_class=HTMLResponse)
    def docs():
        """Operator panel (same origin as the API, works fully offline)."""
        return render_docs(site=site, role=role, peer=peer)

    @app.get("/", include_in_schema=False)
    def root():
        return HTMLResponse(
            '<meta http-equiv="refresh" content="0; url=/docs">'
            '<a href="/docs">/docs</a>'
        )

    @app.middleware("http")
    async def attach_request_id(request: Request, call_next):
        import uuid

        request.state.request_id = request.headers.get("X-Request-Id") or uuid.uuid4().hex
        response = await call_next(request)
        response.headers["X-Request-Id"] = request.state.request_id
        return response

    # ---- helpers ---------------------------------------------------------
    def run_mutation(fn):
        return _retry(lambda: _with_tx(fn))

    def _with_tx(fn):
        with db.mutation_tx(eng) as conn:
            numbering._lock(conn)
            return fn(conn)

    def peer_call(method: str, path: str, payload=None, timeout=3.0):
        if not peer:
            raise PeerUnavailable("PEER_BASE_URL is not configured")
        try:
            with httpx.Client(base_url=peer, timeout=timeout) as client:
                r = client.request(method, path, json=payload)
        except httpx.HTTPError as exc:
            raise PeerUnavailable(f"peer {peer} unreachable: {exc}") from exc
        try:
            data = r.json()
        except ValueError:
            data = {"detail": r.text}
        if r.status_code >= 400:
            detail = data.get("detail") if isinstance(data, dict) else data
            if isinstance(detail, dict) and detail.get("code") == "peer_unavailable":
                raise PeerUnavailable(detail.get("message", "peer unavailable"))
            raise Conflict(f"peer returned {r.status_code}: {detail}")
        return data

    # ---- error handling --------------------------------------------------
    @app.exception_handler(NumberingError)
    async def numbering_error(_request: Request, exc: NumberingError):
        content = {"detail": {"code": getattr(exc, "code", "error"), "message": str(exc)}}
        # ReceiptPending carries the current synchronisation progress so the
        # caller can decide when to retry without a second round-trip.
        extra = getattr(exc, "detail", None)
        if extra:
            content["detail"]["sync"] = extra
        return JSONResponse(
            status_code=getattr(exc, "http_status", 409),
            content=content,
        )

    @app.exception_handler(OperationalError)
    async def db_error(_request: Request, exc: OperationalError):
        return JSONResponse(
            status_code=503,
            content={"detail": {"code": "database_unavailable", "message": str(exc.orig)}},
        )

    # ---- endpoints -------------------------------------------------------
    @app.get("/healthz", summary="Liveness/readiness (also checks the database)")
    def healthz():
        try:
            with db.read_tx(eng) as conn:
                conn.execute(text("SELECT 1"))
        except Exception as exc:  # noqa: BLE001
            return JSONResponse(status_code=503, content={"ok": False, "error": str(exc)})
        return {"ok": True, "site": site, "role": role}

    @app.get("/api/config", summary="Current numbering configuration")
    def get_config():
        with db.read_tx(eng) as conn:
            cfg = numbering.load_config(conn)
            return {"site": site, "role": role, "config": cfg.as_dict() if cfg else None}

    @app.post("/api/config", summary="Set the total range and the legacy reserve")
    def set_config(body: ConfigureRange):
        result = run_mutation(
            lambda conn: numbering.configure(
                conn, body.lo, body.hi, body.reserve, site=site
            )
        )
        return {"site": site, **result}

    @app.get("/api/status", summary="Live counters, next number and hand-over state")
    def get_status():
        with db.read_tx(eng) as conn:
            return numbering.status(conn, site=site, control=control)

    @app.post("/api/releases", status_code=201, summary="Publish a sample release (allocate a serial)")
    def create_release(request: Request, body: CreateRelease):
        ref = _client_ref(request, body.client_ref)
        if body.origin == "old" and not ref:
            # A re-routed legacy request without an idempotency key cannot be
            # correlated with any legacy receipt, so it cannot be protected.
            raise HTTPException(
                status_code=400,
                detail={
                    "code": "client_ref_required",
                    "message": "origin='old' requests must carry the original client_ref "
                               "(or an Idempotency-Key header) so the legacy receipt can be matched",
                },
            )
        if ref is None:
            # No explicit idempotency key: generate one per request so that a
            # *server-side* retry after a transient serialization failure can
            # never allocate two numbers for one request.  A client that
            # retries its own HTTP call should send its own key.
            ref = f"auto:{request.state.request_id}"
        result = run_mutation(
            lambda conn: numbering.publish(
                conn,
                numbering.require_config(conn),
                site=site,
                title=body.title,
                client_ref=ref,
                control=control,
                origin=body.origin,
            )
        )
        return {"site": site, **result}

    @app.get("/api/releases", summary="List published records (newest first)")
    def list_releases(limit: int = Query(default=50, ge=1, le=500)):
        with db.read_tx(eng) as conn:
            return {"site": site, "releases": db.list_releases(conn, limit=limit)}

    @app.get("/api/releases/{serial}", summary="Look up one published serial")
    def get_release(serial: int):
        with db.read_tx(eng) as conn:
            row = db.get_release(conn, serial)
            if row is None:
                raise HTTPException(status_code=404, detail={"code": "not_found", "message": f"serial {serial} not found"})
            return {"site": site, **row}

    @app.get("/api/events", summary="Journal of numbering/hand-over events")
    def get_events(limit: int = Query(default=50, ge=1, le=500)):
        with db.read_tx(eng) as conn:
            return {"site": site, "events": db.list_events(conn, limit=limit)}

    @app.post("/api/seal", summary="[old] Seal the legacy prefix at committed data and free the tail")
    def seal():
        result = run_mutation(
            lambda conn: numbering.seal_legacy(
                conn, numbering.require_config(conn), site=site, control=control
            )
        )
        return {
            "site": site,
            "sealed": True,
            "already": result.already,
            "ceiling": result.ceiling,
            "tail": result.tail,
        }

    @app.put("/internal/tail", summary="[internal] New site accepts a handed-over tail (idempotent)")
    def internal_accept_tail(payload: dict = Body(...)):
        result = run_mutation(
            lambda conn: numbering.apply_tail(
                conn, numbering.require_config(conn), payload, site=site, control=control
            )
        )
        return {"site": site, **result}

    @app.put("/internal/sealed", summary="[internal] New site records that the legacy site is sealed")
    def internal_sealed(payload: dict | None = Body(default=None)):
        result = run_mutation(
            lambda conn: numbering.record_peer_sealed(conn, payload, site=site, control=control)
        )
        return {"site": site, **result}

    @app.post("/internal/ack", summary="[internal] Old site records the peer's acknowledgement")
    def internal_ack(payload: dict = Body(...)):
        result = run_mutation(
            lambda conn: numbering.record_ack(conn, payload, site=site, control=control)
        )
        return {"site": site, **result}

    @app.post(
        "/api/handover",
        summary="Seal here, deliver the tail to the peer, record the acknowledgement (retryable)",
    )
    def handover():
        """Full hand-over, safe to retry from either side after a crash/restart.

        Steps, each idempotent on its own:

        1. Old site seals its prefix (``POST /api/seal``).
        2. Old site ``PUT``s the tail to the new site, which validates and
           records it.
        3. New site echoes a signed-off summary; the old site stores it.

        If the peer is down in step 2 the seal result is still committed and
        the call returns 503 with the pending tail, so the operator can simply
        retry ``/api/handover`` (or ``/api/handover/retry`` on the new site)
        after the link is back.  The numbers do not move in the meantime.
        """
        if not control:
            raise HTTPException(
                status_code=409,
                detail={"code": "wrong_role", "message": "hand-over is driven from the old/legacy site"},
            )
        seal_result = run_mutation(
            lambda conn: numbering.seal_legacy(
                conn, numbering.require_config(conn), site=site, control=control
            )
        )
        tail = seal_result.tail
        cfg = None
        with db.read_tx(eng) as conn:
            cfg = numbering.load_config(conn)
        cfg_payload = cfg.as_dict() if cfg else None
        if tail is None:
            # No unused number remains in the prefix, but the peer should
            # still learn that the legacy site is sealed.
            notice = {"sealed": True, "ceiling": seal_result.ceiling,
                      "tail": None, "config": cfg_payload}
            try:
                peer_call("PUT", "/internal/sealed", notice)
                run_mutation(
                    lambda conn: numbering.record_notice_delivered(
                        conn, site=site, control=control
                    )
                )
            except PeerUnavailable as exc:
                raise HTTPException(
                    status_code=503,
                    detail={
                        "code": "handover_pending",
                        "message": f"legacy range is sealed at {seal_result.ceiling}; "
                                   f"there is no tail, but the seal notice was not "
                                   f"delivered yet: {exc}",
                        "sealed": True,
                        "ceiling": seal_result.ceiling,
                        "tail": None,
                    },
                )
            return {
                "site": site,
                "sealed": True,
                "ceiling": seal_result.ceiling,
                "tail": None,
                "delivered": True,
                "message": "nothing to hand over; every reserved number was used",
            }
        delivery = {**tail, "config": cfg_payload}
        try:
            peer_result = peer_call("PUT", "/internal/tail", delivery)
        except PeerUnavailable as exc:
            raise HTTPException(
                status_code=503,
                detail={
                    "code": "handover_pending",
                    "message": f"legacy range is sealed at {seal_result.ceiling}; "
                               f"tail {tail['lo']}..{tail['hi']} is not delivered yet: {exc}",
                    "sealed": True,
                    "ceiling": seal_result.ceiling,
                    "tail": tail,
                },
            )
        ack = {
            "lo": tail["lo"],
            "hi": tail["hi"],
            "ceiling": tail["ceiling"],
            "accepted_by": peer_result.get("site", peer_name),
        }
        run_mutation(lambda conn: numbering.record_ack(conn, ack, site=site, control=control))
        return {
            "site": site,
            "sealed": True,
            "ceiling": seal_result.ceiling,
            "tail": tail,
            "delivered": True,
            "peer": peer_result,
        }

    @app.post(
        "/api/handover/retry",
        summary="[new] Ask the old site to (re)deliver the hand-over; usable after either side restarts",
    )
    def handover_retry():
        """Pull-based retry, callable from the receiving site.

        The old site exposes its current tail via ``GET /internal/tail``; this
        endpoint fetches it with ``?finalize=1`` which performs the seal +
        delivery on the old side and returns the tail, then lets this site
        verify/accept it (a no-op if already accepted).
        """
        if control:
            raise HTTPException(
                status_code=409,
                detail={"code": "wrong_role", "message": "retry is pulled from the new site; use /api/handover on the old site"},
            )
        data = peer_call("POST", "/internal/handover", {"finalize": True})
        if not data.get("sealed"):
            return {"site": site, "sealed": False, "tail": None, "message": "peer has not sealed yet"}
        tail = data.get("tail")
        if tail is None:
            notice = {"sealed": True, "ceiling": data.get("ceiling"),
                      "tail": None, "config": data.get("config")}
            run_mutation(
                lambda conn: numbering.record_peer_sealed(conn, notice, site=site, control=control)
            )
            return {"site": site, "sealed": True, "tail": None, "message": "nothing to hand over"}
        accepted = run_mutation(
            lambda conn: numbering.apply_tail(
                conn, numbering.require_config(conn), tail, site=site, control=control
            )
        )
        return {"site": site, "sealed": True, "tail": tail, "accepted": accepted}

    @app.post(
        "/internal/handover",
        summary="[internal] Old site materialises seal+tail for the new site's pull-retry",
    )
    def internal_handover(_payload: dict | None = Body(default=None)):
        if not control:
            raise HTTPException(
                status_code=409,
                detail={"code": "wrong_role", "message": "only the old site seals"},
            )
        seal_result = run_mutation(
            lambda conn: numbering.seal_legacy(
                conn, numbering.require_config(conn), site=site, control=control
            )
        )
        cfg = None
        with db.read_tx(eng) as conn:
            cfg = numbering.load_config(conn)
        return {
            "site": site,
            "sealed": True,
            "ceiling": seal_result.ceiling,
            "tail": seal_result.tail,
            "config": cfg.as_dict() if cfg else None,
        }

    # ---- legacy receipt synchronisation ----------------------------------
    @app.get(
        "/internal/receipts",
        summary="[internal] Old site: one page of committed release receipts",
    )
    def internal_receipts(
        after_serial: int = Query(..., ge=0, description="return only serials greater than this"),
        limit: int = Query(50, ge=SYNC_MIN_BATCH, le=SYNC_MAX_BATCH),
        delay: float = Query(0.0, ge=0.0, le=30.0, include_in_schema=False),
    ):
        """Read-only page of legacy receipts in serial order.

        Safe to call while the legacy site is still issuing: it only reads
        committed rows.  ``delay`` is an undocumented test hook enabled by
        GSNS_TEST_HOOKS so the test-suite can prove other requests are not
        blocked while a synchronisation round-trip is in flight.
        """
        if not control:
            raise HTTPException(
                status_code=409,
                detail={"code": "wrong_role", "message": "legacy receipts live on the old site"},
            )
        if delay and os.environ.get("GSNS_TEST_HOOKS") != "1":
            delay = 0.0
        with db.read_tx(eng) as conn:
            return numbering.legacy_receipt_page(
                conn, numbering.require_config(conn),
                after_serial=after_serial, limit=limit, delay=delay,
            )

    @app.get("/api/sync/status", summary="[new] Legacy-receipt synchronisation progress")
    def sync_status_endpoint():
        if control:
            raise HTTPException(
                status_code=409,
                detail={"code": "wrong_role",
                        "message": "receipt synchronisation is driven from the new site"},
            )
        with db.read_tx(eng) as conn:
            return {"site": site, **numbering.sync_status(conn, site=site, control=control)}

    @app.post(
        "/api/sync/receipts",
        summary="[new] Pull one batch (1-100) of legacy receipts from the old site",
    )
    def sync_receipts(limit: int = Query(default=50, ge=SYNC_MIN_BATCH, le=SYNC_MAX_BATCH)):
        """Operator-driven, resumable receipt synchronisation (callable from /swagger).

        The legacy HTTP read happens *outside* any local transaction/lock, so a
        slow or unreachable legacy site never blocks ordinary publishes or
        replays of already-synchronised keys.  The committed cursor is the
        highest legacy serial stored locally, so after a disconnect or a
        restart the next call resumes from exactly that point.
        """
        if control:
            raise HTTPException(
                status_code=409,
                detail={"code": "wrong_role",
                        "message": "receipt synchronisation is driven from the new site"},
            )
        with db.read_tx(eng) as conn:
            cfg = numbering.require_config(conn)
            cursor_state = db.get_state(conn, numbering.K_SYNC_CURSOR)
            cursor = int(cursor_state) if cursor_state is not None else cfg.lo - 1

        try:
            page = peer_call("GET", f"/internal/receipts?after_serial={cursor}&limit={limit}")
        except PeerUnavailable as exc:
            # Nothing was fetched, nothing is committed: the persisted cursor
            # is untouched and the next call resumes from the same position.
            raise HTTPException(
                status_code=503,
                detail={
                    "code": "sync_peer_unavailable",
                    "message": f"cannot pull legacy receipts right now: {exc}",
                    "last_synced_serial": cursor,
                },
            )
        result = run_mutation(
            lambda conn: numbering.store_receipt_page(
                conn, numbering.require_config(conn), page, site=site, control=control
            )
        )
        return {"site": site, "batch": result, "page_size": len(page.get("receipts", []))}

    return app


# Module-level app for ``uvicorn app.instance_app:app`` / docker compose.
ROLE = os.environ.get("ROLE", "old")
SITE_NAME = os.environ.get("SITE_NAME", ROLE)
PEER_BASE_URL = os.environ.get("PEER_BASE_URL")
app = create_app(role=ROLE, peer_url=PEER_BASE_URL, site_name=SITE_NAME)
