"""In-process two-site test harness.

Starts two real PostgreSQL clusters (bundled with the ``pgserver`` wheel) and
two real uvicorn servers, each serving ``app.instance_app.create_app`` with its
own database and a peer URL pointing at the other.  This is the same wiring as
docker-compose, minus containers, so the API, the HTTP hand-over and the
database semantics are exercised exactly as deployed.
"""
from __future__ import annotations

import socket
import tempfile
import threading
import time
from pathlib import Path

import httpx
import uvicorn

from app import db
from app.instance_app import create_app

ROOT = Path(__file__).resolve().parents[1]


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class EmbeddedPostgres:
    """One private PostgreSQL cluster listening on a real TCP port."""

    def __init__(self, base: Path, name: str):
        self.base = base
        self.name = name
        self.dir = base / f"pg-{name}"
        self.port = _free_port()
        self.proc = None

    def _exe(self, name: str) -> str:
        from pgserver import postgres_server

        return str(postgres_server.POSTGRES_BIN_PATH / name)

    def _init(self):
        import subprocess

        if not (self.dir / "PG_VERSION").exists():
            self.dir.mkdir(parents=True, exist_ok=True)
            subprocess.run(
                [self._exe("initdb"), "-D", str(self.dir), "-U", "postgres",
                 "-A", "trust", "--no-sync"],
                check=True, capture_output=True, text=True,
            )

    def start(self):
        import subprocess

        self._init()
        sock = self.base / f"sock-{self.name}"
        sock.mkdir(exist_ok=True)
        subprocess.run(
            [self._exe("pg_ctl"), "-D", str(self.dir), "-w",
             "-l", str(self.base / f"pg-{self.name}.log"),
             "-o", f"-p {self.port} -h 127.0.0.1 -k {sock}", "start"],
            check=True, capture_output=True, text=True,
        )
        self._wait()
        self.create_db("gsns")

    def _wait(self, timeout=30):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.5):
                    return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError(f"postgres {self.name} did not start")

    def create_db(self, name: str):
        import subprocess

        subprocess.run(
            [self._exe("psql"), "-h", "127.0.0.1", "-p", str(self.port),
             "-U", "postgres", "-d", "postgres", "-c", f'CREATE DATABASE "{name}"'],
            check=True, capture_output=True, text=True,
        )

    def url(self, database="gsns") -> str:
        return f"postgresql+psycopg://postgres@127.0.0.1:{self.port}/{database}"

    def stop(self, mode="fast"):
        import subprocess

        subprocess.run(
            [self._exe("pg_ctl"), "-D", str(self.dir), "-w", "-m", mode, "stop"],
            check=False, capture_output=True, text=True,
        )

    def kill(self):
        import os
        import signal

        pidfile = self.dir / "postmaster.pid"
        if pidfile.exists():
            pid = int(pidfile.read_text().splitlines()[0])
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            for _ in range(100):
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    break
                time.sleep(0.05)


class Server:
    """A uvicorn server for one site, restartable on a fixed port."""

    def __init__(self, *, role: str, db_url: str, port: int, peer_url: str):
        self.role = role
        self.db_url = db_url
        self.port = port
        self.peer_url = peer_url
        self._server: uvicorn.Server | None = None
        self._thread: threading.Thread | None = None
        self._engine = None

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self):
        self._engine = db.make_engine(self.db_url)
        app = create_app(
            role=self.role,
            engine=self._engine,
            peer_url=self.peer_url,
            site_name=self.role,
        )
        # Enable the undocumented test hooks (e.g. the legacy receipts delay
        # parameter) for in-process tests.
        import os as _os

        _os.environ["GSNS_TEST_HOOKS"] = "1"
        config = uvicorn.Config(app, host="127.0.0.1", port=self.port, log_level="warning")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)
        self._thread.start()
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                r = httpx.get(self.base_url + "/healthz", timeout=0.5)
                if r.status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(0.1)
        raise RuntimeError(f"server {self.role} did not start")

    def stop(self):
        if self._server is not None:
            self._server.should_exit = True
        if self._thread is not None:
            self._thread.join(timeout=10)
        if self._engine is not None:
            self._engine.dispose()
        self._server = None
        self._thread = None
        self._engine = None

    def client(self) -> httpx.Client:
        return httpx.Client(base_url=self.base_url, timeout=20.0)


class Lab:
    def __init__(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="gsns-test-")
        self.base = Path(self.tmp.name)
        self.pg_old = EmbeddedPostgres(self.base, "old")
        self.pg_new = EmbeddedPostgres(self.base, "new")
        old_port = _free_port()
        new_port = _free_port()
        self.old = Server(role="old", db_url=self.pg_old.url(), port=old_port,
                          peer_url=f"http://127.0.0.1:{new_port}")
        self.new = Server(role="new", db_url=self.pg_new.url(), port=new_port,
                          peer_url=f"http://127.0.0.1:{old_port}")

    def start(self):
        self.pg_old.start()
        self.pg_new.start()
        self.old.start()
        self.new.start()
        return self

    def stop(self):
        for s in (self.old, self.new):
            try:
                s.stop()
            except Exception:
                pass
        for p in (self.pg_old, self.pg_new):
            try:
                p.stop("immediate")
            except Exception:
                pass
        self.tmp.cleanup()
