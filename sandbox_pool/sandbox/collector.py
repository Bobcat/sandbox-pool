"""Collect an immutable output mount without following guest-created links."""

import ctypes
import os
from pathlib import Path
import stat
import struct

from .. import files


_LIBC = ctypes.CDLL(None, use_errno=True)
# Linux x86-64 openat2, with RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_XDEV.
_OPENAT2 = 437
_RESOLVE = 0x08 | 0x04 | 0x01


def _open(directory: int, name: str, flags: int) -> int:
    how = struct.pack("=QQQ", flags | os.O_CLOEXEC, 0, _RESOLVE)
    fd = _LIBC.syscall(_OPENAT2, directory, os.fsencode(name), how, len(how))
    if fd < 0:
        raise OSError(ctypes.get_errno(), "Cannot open output entry")
    return fd


def write_tree(root: int, target, count: int, size: int) -> None:
    def visit(directory: int, prefix: str) -> None:
        nonlocal count, size
        with os.scandir(directory) as entries:
            for entry in entries:
                count += 1
                if count > files.MAX_ENTRIES:
                    raise files.QuotaExceeded
                path = prefix + "/" + entry.name
                files.check_path(path)
                # O_PATH checks the type without opening a device or waiting on a FIFO.
                handle = _open(directory, entry.name, os.O_PATH | os.O_NOFOLLOW)
                try:
                    info = os.fstat(handle)
                    folder = stat.S_ISDIR(info.st_mode)
                    if not folder and (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1):
                        raise ValueError("Unsupported output entry")
                    length = -1 if folder else info.st_size
                    size += max(length, 0)
                    if size > files.MAX_BYTES:
                        raise files.QuotaExceeded
                    flags = os.O_DIRECTORY if folder else os.O_NONBLOCK
                    fd = _open(directory, entry.name, os.O_RDONLY | flags)
                    try:
                        if not os.path.samestat(info, os.fstat(fd)):
                            raise ValueError("Output entry changed")
                        name = path.encode()
                        target.write(files.HEADER.pack(len(name), length, info.st_mtime_ns) + name)
                        if folder:
                            visit(fd, path)
                        while length > 0:
                            data = os.read(fd, min(length, 65536))
                            if not data:
                                raise ValueError("Short read")
                            target.write(data)
                            length -= len(data)
                    finally:
                        os.close(fd)
                finally:
                    os.close(handle)

    visit(root, "output")


def collect(mount: Path, work: Path, guest: int, usage: tuple[int, int]) -> None:
    """The child sees only the sealed tree and a private result descriptor."""
    with (work / "collecting").open("xb") as target:
        pid = os.fork()
        if not pid:
            try:
                fd = target.fileno()
                os.closerange(0, fd)
                os.closerange(fd + 1, 2**31 - 1)
                # Private mount, IPC and network namespaces for the collector.
                if _LIBC.unshare(0x00020000 | 0x08000000 | 0x40000000) != 0:
                    os._exit(4)
                os.chroot(mount)
                os.chdir("/")
                os.setgroups([])
                os.setresgid(guest, guest, guest)
                os.setresuid(guest, guest, guest)
                # PR_SET_NO_NEW_PRIVS and Linux capability ABI v3 (two 32-bit sets).
                header = (ctypes.c_uint32 * 2)(0x20080522, 0)
                caps = (ctypes.c_uint32 * 6)()
                if (not guest or os.getresuid() != (guest,) * 3 or os.getresgid() != (guest,) * 3
                        or os.getgroups() or _LIBC.prctl(38, 1, 0, 0, 0) != 0
                        or _LIBC.capget(header, caps) != 0 or any(caps)):
                    os._exit(4)
                try:
                    root = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
                    write_tree(root, target, *usage)
                    target.flush()
                except files.QuotaExceeded:
                    os._exit(2)
                except (ValueError, struct.error):
                    os._exit(1)
                except OSError:
                    os._exit(3)
                os._exit(0)
            except BaseException:
                os._exit(4)
        code = os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])
    if code == 0:
        (work / "collecting").rename(work / "returned")
    elif code in (1, 2, 3):
        (work / "discarded").write_text({1: "invalid_tree", 2: "quota", 3: "unreadable"}[code])
    else:
        raise RuntimeError("Output collection failed")
