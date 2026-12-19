"""Bind the private socket with the configured client account's ACL."""

from contextlib import contextmanager
import os
from pathlib import Path
import socket
import stat
import subprocess


def _grant_access(path: Path, app_uid: int, mode: str) -> None:
    subprocess.run(["/usr/bin/setfacl", "-m", f"u:{app_uid}:{mode}", "--", path],
                   stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True, timeout=2)


@contextmanager
def listen(runtime: Path, app_uid: int, *, name: str = "pool.sock"):
    info = runtime.lstat()
    # The ACL for traversal adds the group execute mask on a restart.
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) not in {0o700, 0o710}):
        raise RuntimeError("Runner socket directory is not private")
    path = runtime / name
    try:
        old = path.lstat()
    except FileNotFoundError:
        pass
    else:
        if not stat.S_ISSOCK(old.st_mode) or old.st_uid != os.geteuid():
            raise RuntimeError("Refusing to replace an unexpected runner socket path")
        path.unlink()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(path))
        try:
            path.chmod(0o600)
            _grant_access(runtime, app_uid, "--x")
            _grant_access(path, app_uid, "rw-")
            listener.listen(16)
            yield listener
        finally:
            path.unlink(missing_ok=True)
