#!/usr/bin/env python3
"""Local lab controller for the serial-number hand-over exercise.

The grading / CI environment used for this exercise has no Docker daemon and
no system PostgreSQL.  This controller therefore runs the *same* two FastAPI
applications (app/instance_app.py) under uvicorn, and gives each one its own
private PostgreSQL 16 cluster via the ``pgserver`` wheel (a bundled,
user-space PostgreSQL distribution).  Cluster + process failure modes map
1:1 onto the compose deployment:

    labctl.py up             -> docker compose up -d
    labctl.py down           -> docker compose down
    labctl.py kill  old      -> docker stop gsns-old   (simulated link/instance loss)
    labctl.py start old      -> docker start gsns-old
    labctl.py kill  pg-old   -> kill the old site's PostgreSQL
    labctl.py start pg-old   -> restart the old site's PostgreSQL

``docker compose`` remains the primary, supported deployment (see
docker-compose.yml); this script exists so the drills can be executed and
verified in the sandbox, and is the basis for the recorded drill output.
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN = ROOT / ".lab"
LOGS = RUN / "logs"
PGDATA = RUN / "pg"
SOCKDIR = RUN / "sock"
STATE = RUN / "lab.json"

SITES = {
    "old": {"app_port": 9101, "pg_port": 9201, "db": "gsns_old"},
    "new": {"app_port": 9102, "pg_port": 9202, "db": "gsns_new"},
}


def _mkdirs():
    for d in (RUN, LOGS, PGDATA, SOCKDIR):
        d.mkdir(parents=True, exist_ok=True)
    SOCKDIR.chmod(0o777)


def _pg_exe(name):
    from pgserver import postgres_server

    return str(postgres_server.POSTGRES_BIN_PATH / name)


def pg_data_dir(site):
    return PGDATA / site


def pg_socket_dir(site):
    return SOCKDIR / site


def pg_is_running(site):
    pidfile = pg_data_dir(site) / "postmaster.pid"
    if not pidfile.exists():
        return False
    try:
        pid = int(pidfile.read_text().splitlines()[0])
    except (ValueError, IndexError):
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    # Also require the port to accept connections.
    try:
        with socket.create_connection(("127.0.0.1", SITES[site]["pg_port"]), timeout=1):
            return True
    except OSError:
        return False


def pg_cmd(site, *args, check=True):
    return subprocess.run(
        [_pg_exe("pg_ctl"), "-D", str(pg_data_dir(site)), *args],
        text=True,
        capture_output=True,
        check=check,
    )


def init_pg(site):
    data = pg_data_dir(site)
    _mkdirs()
    if not (data / "PG_VERSION").exists():
        data.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            [_pg_exe("initdb"), "-D", str(data), "-U", "postgres", "-A", "trust", "--no-sync"],
            check=True,
            text=True,
            capture_output=True,
        )


def start_pg(site):
    init_pg(site)
    if pg_is_running(site):
        return
    sock = pg_socket_dir(site)
    sock.mkdir(parents=True, exist_ok=True)
    sock.chmod(0o777)
    pg_cmd(
        site,
        "-w",
        "-l", str(LOGS / f"pg-{site}.log"),
        "-o", f"-p {SITES[site]['pg_port']} -h 127.0.0.1 -k {sock}",
        "start",
    )
    deadline = time.time() + 30
    while time.time() < deadline:
        if pg_is_running(site):
            return
        time.sleep(0.2)
    raise RuntimeError(f"postgres for {site} did not start")


def stop_pg(site, mode="fast"):
    if not (pg_data_dir(site) / "postmaster.pid").exists():
        return
    pg_cmd(site, "-w", "-m", mode, "stop", check=False)


def kill_pg(site):
    """Simulate a hard crash of the site's database (SIGKILL postmaster)."""
    pidfile = pg_data_dir(site) / "postmaster.pid"
    if not pidfile.exists():
        return
    pid = int(pidfile.read_text().splitlines()[0])
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    # Wait for it to be reaped / go away.
    for _ in range(100):
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            break
        time.sleep(0.1)


def db_url(site):
    p = SITES[site]
    return f"postgresql+psycopg://postgres@127.0.0.1:{p['pg_port']}/{p['db']}"


def ensure_db(site):
    p = SITES[site]
    psql = _pg_exe("psql")
    env = dict(os.environ, PGPASSWORD="")
    base = ["-h", "127.0.0.1", "-p", str(p["pg_port"]), "-U", "postgres", "-d", "postgres"]
    out = subprocess.run(
        [psql, *base, "-tAc", f"SELECT 1 FROM pg_database WHERE datname='{p['db']}'"],
        text=True,
        capture_output=True,
        env=env,
    )
    if out.stdout.strip() != "1":
        subprocess.run([psql, *base, "-c", f'CREATE DATABASE "{p["db"]}"'], check=True,
                       text=True, capture_output=True, env=env)


def _pids_listening_on(port: int) -> list[int]:
    """Find processes whose command line mentions this app port.

    Used as a backstop for ``reset``/``down``: a previous PID file may have been
    removed with the run directory while the process kept running, and we must
    not leave an old server bound to the port.
    """
    pids = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            cmd = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            continue
        if "uvicorn" in cmd and f"--port {port}" in cmd and "app.instance_app" in cmd:
            pids.append(int(entry.name))
    return pids


def kill_all_apps():
    for site, cfg in SITES.items():
        for pid in _pids_listening_on(cfg["app_port"]):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        app_pid_file(site).unlink(missing_ok=True)


def app_pid_file(site):
    return RUN / f"app-{site}.pid"


def app_is_running(site):
    f = app_pid_file(site)
    if not f.exists():
        return False
    try:
        pid = int(f.read_text())
    except ValueError:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def start_app(site):
    if app_is_running(site):
        return
    p = SITES[site]
    env = dict(os.environ)
    env.update(
        SITE=site,
        ROLE=site,
        SITE_NAME=site,
        DATABASE_URL=db_url(site),
        PEER_BASE_URL=f"http://127.0.0.1:{SITES['new' if site == 'old' else 'old']['app_port']}",
        GSNS_TEST_HOOKS="1",
    )
    log = open(LOGS / f"app-{site}.log", "ab")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.instance_app:app",
         "--host", "127.0.0.1", "--port", str(p["app_port"]), "--log-level", "info"],
        cwd=str(ROOT), env=env, stdout=log, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    app_pid_file(site).write_text(str(proc.pid))
    _wait_http(f"http://127.0.0.1:{p['app_port']}/healthz")


def stop_app(site):
    f = app_pid_file(site)
    if not f.exists():
        return
    try:
        pid = int(f.read_text())
    except ValueError:
        f.unlink(missing_ok=True)
        return
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    for _ in range(100):
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            break
        time.sleep(0.1)
    else:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    f.unlink(missing_ok=True)


def kill_app(site):
    f = app_pid_file(site)
    if not f.exists():
        return
    try:
        pid = int(f.read_text())
        os.kill(pid, signal.SIGKILL)
    except (ProcessLookupError, ValueError):
        pass
    f.unlink(missing_ok=True)


def _http_ok(url, timeout=1.0):
    import urllib.request

    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return r.status == 200
    except Exception:
        return False


def _wait_http(url, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if _http_ok(url):
            return
        time.sleep(0.2)
    raise RuntimeError(f"service at {url} did not become ready; see {LOGS}")


def status():
    out = {}
    for site in SITES:
        out[site] = {
            "app": app_is_running(site),
            "pg": pg_is_running(site),
            "app_url": f"http://127.0.0.1:{SITES[site]['app_port']}",
            "db": SITES[site]["db"],
        }
    return out


def cmd_up(_args):
    _mkdirs()
    # A stale server from a previous run would keep the port and silently serve
    # old code; clear any leftovers before starting.
    for site in SITES:
        if not app_is_running(site):
            for pid in _pids_listening_on(SITES[site]["app_port"]):
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
    for site in SITES:
        start_pg(site)
        ensure_db(site)
        # Schema/seed is applied by the apps themselves on startup.
    for site in SITES:
        start_app(site)
    print(json.dumps(status(), indent=2))


def cmd_down(_args):
    for site in SITES:
        stop_app(site)
    kill_all_apps()
    for site in SITES:
        stop_pg(site)
    print(json.dumps(status(), indent=2))


def cmd_reset(_args):
    cmd_down(None)
    import shutil

    for site in SITES:
        shutil.rmtree(pg_data_dir(site), ignore_errors=True)
    print(json.dumps(status(), indent=2))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("up", "down", "reset", "status"):
        sub.add_parser(name)
    for name in ("start", "stop", "kill", "start-pg", "stop-pg", "kill-pg", "restart"):
        p = sub.add_parser(name)
        p.add_argument("site", choices=["old", "new"])
    args = ap.parse_args()

    if args.cmd == "up":
        cmd_up(args)
    elif args.cmd == "down":
        cmd_down(args)
    elif args.cmd == "reset":
        cmd_reset(args)
    elif args.cmd == "status":
        print(json.dumps(status(), indent=2))
    elif args.cmd == "start":
        start_app(args.site)
        print(json.dumps(status()[args.site], indent=2))
    elif args.cmd == "stop":
        stop_app(args.site)
        print(json.dumps(status()[args.site], indent=2))
    elif args.cmd == "kill":
        kill_app(args.site)
        print(json.dumps(status()[args.site], indent=2))
    elif args.cmd == "restart":
        stop_app(args.site)
        start_app(args.site)
        print(json.dumps(status()[args.site], indent=2))
    elif args.cmd == "start-pg":
        start_pg(args.site)
        print(json.dumps(status()[args.site], indent=2))
    elif args.cmd == "stop-pg":
        stop_pg(args.site)
        print(json.dumps(status()[args.site], indent=2))
    elif args.cmd == "kill-pg":
        kill_pg(args.site)
        print(json.dumps(status()[args.site], indent=2))


if __name__ == "__main__":
    main()
