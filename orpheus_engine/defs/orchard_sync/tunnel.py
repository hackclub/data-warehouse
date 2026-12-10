"""Optional SSH TCP-bridging helper for local development against private Orchard DBs.

In production on the warehouse host, ``orchard-sync`` connects directly to
private cluster database services. On developer machines that cannot reach
private cluster services directly, this module binds an ephemeral
``127.0.0.1`` listener and bridges each accepted TCP stream across
``WAREHOUSE_SSH_RELAY`` (supporting both single-hop and multi-hop SSH relays,
matching ``bin/_warehouse_relay.py``).
"""

from __future__ import annotations

import logging
import os
import shlex
import socket
import subprocess
import threading
from pathlib import Path

logger = logging.getLogger(__name__)

RELAY_ENV_VAR = "WAREHOUSE_SSH_RELAY"
_REPO_ROOT = Path(__file__).resolve().parents[3]
_CHUNK_SIZE = 65536

# Runs on the final warehouse host to bridge stdin/stdout <-> target TCP socket.
_REMOTE_TCP_BRIDGE = (
    "import os,select,socket,sys\n"
    "s=socket.create_connection((sys.argv[1],int(sys.argv[2])),timeout=15)\n"
    "s.settimeout(None)\n"
    "s.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1)\n"
    "r=[0,s]\n"
    "def w_stdout(buf):\n"
    "    mv = memoryview(buf)\n"
    "    while mv:\n"
    "        n = os.write(1, mv)\n"
    "        mv = mv[n:]\n"
    "while r:\n"
    "    ready, _, _ = select.select(r, [], [], 30.0)\n"
    "    for src in ready:\n"
    "        if src == 0:\n"
    "            data = os.read(0, 65536)\n"
    "            if not data:\n"
    "                r.remove(0)\n"
    "                try:\n"
    "                    s.shutdown(socket.SHUT_WR)\n"
    "                except OSError:\n"
    "                    pass\n"
    "            else:\n"
    "                s.sendall(data)\n"
    "        else:\n"
    "            data = s.recv(65536)\n"
    "            if not data:\n"
    "                r.clear()\n"
    "                break\n"
    "            w_stdout(data)\n"
    "s.close()\n"
)


def _dotenv_candidates() -> list[Path]:
    override = os.environ.get("WAREHOUSE_DOTENV")
    if override:
        return [Path(override)]
    return [
        _REPO_ROOT / ".env",
        Path.home() / "dev" / "hackclub" / "data-warehouse" / ".env",
    ]


def resolve_ssh_relay_command(explicit: str | None = None) -> list[str]:
    """Resolve the SSH relay command from an explicit flag, env, or parent ``.env``."""
    raw = (explicit or os.environ.get(RELAY_ENV_VAR) or "").strip()
    if not raw:
        for path in _dotenv_candidates():
            if not path.is_file():
                continue
            for line in path.read_text(encoding="utf-8").splitlines():
                stripped = line.strip()
                if not stripped.startswith(f"{RELAY_ENV_VAR}="):
                    continue
                val = stripped.split("=", 1)[1].strip()
                if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
                    val = val[1:-1]
                if val:
                    raw = val
                    break
            if raw:
                break
    if not raw:
        raise RuntimeError(
            f"{RELAY_ENV_VAR} is not set in the environment or .env; cannot open local SSH tunnel"
        )
    return shlex.split(raw)


def build_relay_argv(
    remote_argv: list[str],
    relay_command: list[str] | None = None,
) -> list[str]:
    """Build a local argv that runs ``remote_argv`` on the final SSH relay host.

    Matches ``bin/_warehouse_relay.py``: every ``ssh`` hop parses its command
    through one additional remote shell, so ``remote_argv`` is quoted once per
    hop beyond the first.
    """
    relay = list(relay_command) if relay_command is not None else resolve_ssh_relay_command()
    hops = sum(1 for tok in relay if tok == "ssh" or tok.endswith("/ssh"))
    if hops < 1:
        raise RuntimeError(f"{RELAY_ENV_VAR} must contain an ssh command")
    remote = " ".join(shlex.quote(word) for word in remote_argv)
    for _ in range(hops - 1):
        remote = shlex.quote(remote)
    return [*relay, remote]


def _signal_terminate_proc(proc: subprocess.Popen[bytes]) -> None:
    """Terminate a child process without closing its pipes (owned by the bridge thread)."""
    if proc.poll() is None:
        try:
            proc.terminate()
        except OSError:
            return


def _reap_and_close_proc(proc: subprocess.Popen[bytes]) -> None:
    """Terminate, reap, and close all pipes of a child process owned by the caller."""
    if proc.poll() is None:
        try:
            proc.terminate()
        except OSError:
            pass
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            try:
                proc.kill()
            except OSError:
                pass
            proc.wait(timeout=3)
    for stream in (proc.stdin, proc.stdout, proc.stderr):
        if stream is not None:
            try:
                stream.close()
            except OSError:
                pass


class SshRelayTunnel:
    """Context manager exposing an ephemeral local TCP endpoint bridged via ``WAREHOUSE_SSH_RELAY``."""

    def __init__(
        self,
        remote_host: str,
        remote_port: int = 5432,
        *,
        relay_command: list[str] | None = None,
    ) -> None:
        if not remote_host or any(ch.isspace() for ch in remote_host):
            raise ValueError(f"invalid remote_host: {remote_host!r}")
        if not (1 <= remote_port <= 65535):
            raise ValueError(f"invalid remote_port: {remote_port!r}")
        self.remote_host = remote_host
        self.remote_port = remote_port
        self._relay_command = list(relay_command) if relay_command is not None else None
        self.local_host = "127.0.0.1"
        self.local_port: int | None = None

        self._resolved_relay: list[str] | None = None
        self._server_sock: socket.socket | None = None
        self._accept_thread: threading.Thread | None = None
        self._closed = threading.Event()
        self._lock = threading.Lock()
        self._active_socks: set[socket.socket] = set()
        self._active_procs: set[subprocess.Popen[bytes]] = set()
        self._worker_threads: set[threading.Thread] = set()

    def __enter__(self) -> "SshRelayTunnel":
        self._resolved_relay = (
            list(self._relay_command)
            if self._relay_command is not None
            else resolve_ssh_relay_command()
        )
        # Validate relay shape before opening the local listener.
        build_relay_argv(["true"], self._resolved_relay)

        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(16)
        srv.settimeout(0.5)
        self._server_sock = srv
        self.local_port = int(srv.getsockname()[1])
        self._closed.clear()

        self._accept_thread = threading.Thread(
            target=self._accept_loop,
            name=f"orchard-ssh-tunnel-{self.local_port}",
            daemon=True,
        )
        self._accept_thread.start()
        return self

    def _accept_loop(self) -> None:
        srv = self._server_sock
        if srv is None:
            return
        while not self._closed.is_set():
            try:
                client_sock, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            worker = threading.Thread(
                target=self._bridge_connection,
                args=(client_sock,),
                daemon=True,
            )
            with self._lock:
                if self._closed.is_set():
                    client_sock.close()
                    break
                self._active_socks.add(client_sock)
                self._worker_threads.add(worker)
            worker.start()

    def _bridge_connection(self, client_sock: socket.socket) -> None:
        proc: subprocess.Popen[bytes] | None = None
        up_thread: threading.Thread | None = None
        err_thread: threading.Thread | None = None
        stderr_tail = bytearray()
        try:
            cmd = build_relay_argv(
                [
                    "python3",
                    "-u",
                    "-c",
                    _REMOTE_TCP_BRIDGE,
                    self.remote_host,
                    str(self.remote_port),
                ],
                self._resolved_relay,
            )
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                bufsize=0,
            )
            with self._lock:
                if self._closed.is_set():
                    _reap_and_close_proc(proc)
                    proc = None
                    return
                self._active_procs.add(proc)

            assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None
            stdin_stream = proc.stdin
            stdout_stream = proc.stdout
            stderr_stream = proc.stderr

            def _drain_stderr() -> None:
                try:
                    while True:
                        chunk = stderr_stream.read(4096)
                        if not chunk:
                            break
                        stderr_tail.extend(chunk)
                        if len(stderr_tail) > 4096:
                            del stderr_tail[:-4096]
                except OSError:
                    pass

            def _pump_sock_to_stdin() -> None:
                try:
                    while True:
                        data = client_sock.recv(_CHUNK_SIZE)
                        if not data:
                            break
                        mv = memoryview(data)
                        while mv:
                            written = stdin_stream.write(mv)
                            if written is None:
                                break
                            mv = mv[written:]
                except OSError:
                    pass
                finally:
                    try:
                        stdin_stream.close()
                    except OSError:
                        pass

            err_thread = threading.Thread(target=_drain_stderr, daemon=True)
            up_thread = threading.Thread(target=_pump_sock_to_stdin, daemon=True)
            err_thread.start()
            up_thread.start()

            try:
                while True:
                    data = stdout_stream.read1(_CHUNK_SIZE) if hasattr(stdout_stream, "read1") else stdout_stream.read(_CHUNK_SIZE)
                    if not data:
                        break
                    client_sock.sendall(data)
            except OSError:
                pass
            finally:
                try:
                    client_sock.shutdown(socket.SHUT_WR)
                except OSError:
                    pass

            up_thread.join(timeout=2.0)
            err_thread.join(timeout=2.0)
            rc = proc.poll()
            if rc is not None and rc != 0 and not self._closed.is_set():
                err = stderr_tail.decode("utf-8", errors="replace").strip()
                if err:
                    logger.warning(
                        "orchard_sync.tunnel remote bridge exited rc=%s for %s:%s: %s",
                        rc,
                        self.remote_host,
                        self.remote_port,
                        err[-240:],
                    )
        finally:
            try:
                client_sock.close()
            except OSError:
                pass
            if proc is not None:
                _signal_terminate_proc(proc)
            if up_thread is not None:
                up_thread.join(timeout=2.0)
            if err_thread is not None:
                err_thread.join(timeout=2.0)
            if proc is not None:
                _reap_and_close_proc(proc)
            with self._lock:
                self._active_socks.discard(client_sock)
                if proc is not None:
                    self._active_procs.discard(proc)
                self._worker_threads.discard(threading.current_thread())

    def close(self) -> None:
        self._closed.set()
        srv = self._server_sock
        self._server_sock = None
        if srv is not None:
            try:
                srv.close()
            except OSError:
                pass

        with self._lock:
            socks = list(self._active_socks)
            procs = list(self._active_procs)
            workers = list(self._worker_threads)

        for sock in socks:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        for proc in procs:
            _signal_terminate_proc(proc)

        if self._accept_thread is not None:
            self._accept_thread.join(timeout=2.0)
            self._accept_thread = None
        for worker in workers:
            worker.join(timeout=3.0)
        # Reap any straggler processes if a worker thread timed out.
        for proc in procs:
            if proc.poll() is None:
                try:
                    proc.kill()
                    proc.wait(timeout=2)
                except (OSError, subprocess.TimeoutExpired):
                    pass

    def __exit__(self, *_exc: object) -> None:
        self.close()
