"""Throwaway local PostgreSQL clusters for the real-Postgres tests.

Each test process (each pytest-xdist worker) runs ``initdb`` once into a
template data directory. Every cluster a test module asks for is a copy of that
template, started on a free loopback port with durability switched off. Copying
takes about 50 ms where ``initdb`` takes about 700 ms, and each module still
gets its own server, so roles, ``pg_hba.conf`` rules and server settings never
leak between modules.

Nothing here touches a real warehouse: the clusters listen on 127.0.0.1 only,
with no Unix socket unless a caller asks for one, and are stopped (and their
files left for pytest to delete) when the fixture ends.

Only the standard library is imported, so the dbt CI job, which runs without
the project installed, can use it too.
"""

from __future__ import annotations

import atexit
import os
import shutil
import socket
import subprocess
import tempfile
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

# Settings a test server does not need: crash safety (the data is thrown away)
# and the JIT compiler (slower than interpreting for the tiny test queries).
TEST_TUNING = (
    "-c fsync=off -c synchronous_commit=off -c full_page_writes=off -c jit=off "
    "-c ssl=off "
    # /tmp is often RAM-backed: recycle WAL early instead of keeping 80 MB+.
    "-c min_wal_size=4MB -c max_wal_size=64MB -c wal_keep_size=0"
)

_template_lock = threading.Lock()
_template_dir: Path | None = None


def pg_bin(name: str) -> str | None:
    """The PostgreSQL server binary ``name`` on PATH or in /usr/lib/postgresql."""
    found = shutil.which(name)
    if found:
        return found
    for candidate in sorted(Path("/usr/lib/postgresql").glob(f"*/bin/{name}"), reverse=True):
        return str(candidate)
    return None


def available() -> bool:
    return bool(pg_bin("initdb") and pg_bin("pg_ctl"))


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _template() -> Path:
    """initdb once per process; later clusters copy this directory."""
    global _template_dir
    with _template_lock:
        if _template_dir is None or not (_template_dir / "PG_VERSION").exists():
            initdb = pg_bin("initdb")
            if not initdb:
                raise RuntimeError("initdb is not installed")
            parent = Path(tempfile.mkdtemp(prefix=f"pg-template-{os.getpid()}-"))
            pgdata = parent / "pgdata"
            result = subprocess.run(
                # -N: no fsync during initdb; the template is rebuilt if lost.
                # 1 MB WAL segments: each copy starts at ~25 MB instead of ~40 MB.
                [
                    initdb, "-D", str(pgdata), "-U", "postgres", "-A", "trust", "-N",
                    "--no-instructions", "--wal-segsize=1",
                ],
                capture_output=True,
                text=True,
            )
            if result.returncode != 0:
                shutil.rmtree(parent, ignore_errors=True)
                raise RuntimeError(
                    f"initdb failed (exit {result.returncode}):\n"
                    f"{(result.stdout + result.stderr)[-2000:]}"
                )
            atexit.register(shutil.rmtree, parent, True)
            _template_dir = pgdata
        return _template_dir


@dataclass
class LocalPostgres:
    root: Path
    pgdata: Path
    port: int
    log: Path
    socket_dir: Path | None = None
    _pg_ctl: str = field(default="", repr=False)
    _running: bool = field(default=False, repr=False)

    def dsn(self, dbname: str = "postgres", user: str = "postgres", password: str | None = None) -> str:
        auth = f"{user}:{password}" if password is not None else user
        return f"postgresql://{auth}@127.0.0.1:{self.port}/{dbname}"

    def kwargs(self, dbname: str = "postgres", user: str = "postgres") -> dict:
        return {"host": "127.0.0.1", "port": self.port, "user": user, "dbname": dbname}

    def stop(self) -> None:
        """Stop the server and delete its data; the log stays for debugging."""
        if self._running:
            subprocess.run(
                [self._pg_ctl, "-D", str(self.pgdata), "-m", "immediate", "-w", "stop"],
                capture_output=True,
                check=False,
            )
            self._running = False
            shutil.rmtree(self.pgdata, ignore_errors=True)

    def __enter__(self) -> "LocalPostgres":
        return self

    def __exit__(self, *_exc) -> None:
        self.stop()


def start(
    root: Path,
    *,
    hba_prepend: Iterable[str] = (),
    hba_append: Iterable[str] = (),
    options: str = "",
    socket_dir: Path | None = None,
    port: int | None = None,
) -> LocalPostgres:
    """Start a fresh cluster under ``root`` (a directory the caller owns).

    The cluster trusts every loopback login as in a plain ``initdb -A trust``.
    ``hba_prepend``/``hba_append`` add ``pg_hba.conf`` lines before or after
    those defaults, and ``options`` adds ``postgres`` command-line settings.
    ``socket_dir`` turns on a Unix socket there; otherwise there is none.
    ``port`` fixes the port (a socket-only server can keep the default 5432);
    by default a free loopback port is picked.
    """
    pg_ctl = pg_bin("pg_ctl")
    if not pg_ctl:
        raise RuntimeError("pg_ctl is not installed")
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    pgdata = root / "pgdata"
    shutil.copytree(_template(), pgdata, symlinks=True)
    pgdata.chmod(0o700)
    prepend, append = list(hba_prepend), list(hba_append)
    if prepend or append:
        hba = pgdata / "pg_hba.conf"
        lines = [line.rstrip("\n") + "\n" for line in prepend]
        lines.append(hba.read_text())
        lines += [line.rstrip("\n") + "\n" for line in append]
        hba.write_text("".join(lines))
    log = root / "log"
    sockets = f"-k {socket_dir}" if socket_dir is not None else "-k ''"
    last_error = ""
    for _ in range(1 if port is not None else 5):
        # Another process can take the probed port before the server binds it.
        chosen = port if port is not None else free_port()
        command_options = f"-p {chosen} -h 127.0.0.1 {sockets} {TEST_TUNING} {options}".strip()
        result = subprocess.run(
            [pg_ctl, "-D", str(pgdata), "-l", str(log), "-o", command_options, "-w", "start"],
            capture_output=True,
            text=True,
        )
        if result.returncode == 0:
            return LocalPostgres(root, pgdata, chosen, log, socket_dir, pg_ctl, True)
        last_error = result.stdout + result.stderr
        if log.exists():
            last_error += log.read_text()[-2000:]
    raise RuntimeError(f"local PostgreSQL did not start:\n{last_error}")


def start_with_password(root: Path, password: str, *, options: str = "") -> LocalPostgres:
    """A cluster that, like the official ``postgres`` Docker image, needs a password.

    Every TCP login uses scram-sha-256 and ``postgres`` has ``password``. The
    password is set over a Unix socket in ``root`` before any TCP login.
    """
    import psycopg2  # only the tests that need it pay for the import

    root = Path(root)
    socket_dir = root / "sock"
    socket_dir.mkdir(parents=True, exist_ok=True)
    server = start(
        root,
        hba_prepend=["host all all 127.0.0.1/32 scram-sha-256"],
        options=f"-c password_encryption=scram-sha-256 {options}".strip(),
        socket_dir=socket_dir,
    )
    try:
        conn = psycopg2.connect(host=str(socket_dir), port=server.port, user="postgres", dbname="postgres")
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("ALTER ROLE postgres PASSWORD %s", (password,))
        finally:
            conn.close()
    except BaseException:
        server.stop()
        raise
    return server
