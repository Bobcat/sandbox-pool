"""Build the pinned Python library archive without importing the wheels."""

import argparse
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import zipfile

from .sandbox.bundle import BASH_IMAGE_HASHES, IMAGE_HASHES, trusted_file


_STDLIB = "usr/lib/python3.12"
_LIB = "lib/x86_64-linux-gnu"
_DISTRO_PACKAGES = ("python3.12-minimal", "libpython3.12-minimal", "libpython3.12-stdlib")
_SKIP = {"__pycache__", "ensurepip", "idlelib", "sitecustomize.py", "test", "tests", "tkinter", "turtledemo", "venv"}
_LOCK = Path(__file__).with_name("python-packages.lock")
_SYSTEM_LOCK = Path(__file__).with_name("python-system-packages.lock")


def _output(*args: str) -> str:
    return subprocess.check_output(args, text=True, env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"})


def verify_system_packages() -> None:
    pinned = dict(line.split() for line in _SYSTEM_LOCK.read_text().splitlines()
                  if line and not line.startswith("#"))
    installed = dict(line.split() for line in _output(
        "dpkg-query", "-W", "-f=${binary:Package} ${Version}\n", *pinned,
    ).splitlines())
    mismatches = [f"{name} (expected {version}, found {installed.get(name, 'missing')})"
                  for name, version in pinned.items() if installed.get(name) != version]
    if mismatches:
        raise ValueError("Sandbox image package versions differ: " + ", ".join(mismatches))


def _copy(source: Path, target: Path) -> None:
    trusted_file(source)
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)


def _stage_stdlib(root: Path) -> None:
    if _output("dpkg", "--verify", *_DISTRO_PACKAGES):
        raise ValueError("The installed CPython packages do not match the pinned distro build")
    for name in sorted(set(_output("dpkg-query", "-L", *_DISTRO_PACKAGES).splitlines())):
        relative = PurePosixPath(name.removeprefix("/"))
        if (relative.is_relative_to(_STDLIB) and not _SKIP.intersection(relative.parts)
                and relative.suffix in {".py", ".so"} and str(relative) not in IMAGE_HASHES):
            source = Path(name).resolve(strict=True)
            if not source.is_relative_to(Path("/") / _STDLIB):
                raise ValueError(f"Standard library file outside CPython: {name}")
            _copy(source, root / relative)


def _stage_wheels(wheels: Path, site: Path) -> None:
    pending = {line.split("--hash=sha256:")[1] for line in _LOCK.read_text().splitlines()
               if line and not line.startswith("#")}
    for path in sorted(wheels.glob("*.whl")):
        with path.open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
            if digest not in pending:
                raise ValueError(f"Unexpected wheel: {path.name}")
            pending.remove(digest)
            source.seek(0)
            with zipfile.ZipFile(source) as wheel:
                for member in wheel.infolist():
                    if member.is_dir():
                        continue
                    relative = PurePosixPath(member.filename)
                    if (relative.is_absolute() or ".." in relative.parts or str(relative) != member.filename
                            or relative.parts[0].endswith(".data")):
                        raise ValueError(f"Unexpected wheel layout: {member.filename}")
                    if _SKIP.intersection(relative.parts):
                        continue
                    target = site / relative
                    target.parent.mkdir(parents=True, exist_ok=True)
                    with wheel.open(member) as entry, target.open("xb") as dest:
                        shutil.copyfileobj(entry, dest)
    if pending:
        raise ValueError("Missing pinned wheels")


def _stage_native_dependencies(root: Path) -> None:
    pending = sorted(root.rglob("*.so*"))
    provided = {path.name for path in pending}
    provided.update(Path(name).name for name in (*IMAGE_HASHES, *BASH_IMAGE_HASHES) if name.startswith("lib"))
    while pending:
        dynamic = _output("readelf", "-d", str(pending.pop()))
        for soname in re.findall(r"\(NEEDED\).*?\[([^\]]+)\]", dynamic):
            if soname in provided:
                continue
            if not re.fullmatch(r"[a-zA-Z0-9_+.-]+\.so(?:\.[a-zA-Z0-9_-]+)*", soname):
                raise ValueError(f"Unexpected shared library name: {soname}")
            system_libs = Path("/usr") / _LIB
            source = (system_libs / soname).resolve(strict=True)
            if source.parent != system_libs:
                raise ValueError(f"Shared library outside the system library directory: {soname}")
            target = root / _LIB / soname
            _copy(source, target)
            provided.add(soname)
            pending.append(target)


def build(wheels: Path, output: Path) -> None:
    verify_system_packages()
    with TemporaryDirectory() as work:
        root = Path(work)
        _stage_stdlib(root)
        _stage_wheels(wheels, root / _STDLIB / "site-packages")
        _stage_native_dependencies(root)
        with output.open("xb") as archive, tarfile.open(fileobj=archive, mode="w") as tar:
            for path in sorted(root.rglob("*")):
                if path.is_file():
                    info = tarfile.TarInfo(path.relative_to(root).as_posix())
                    info.size = path.stat().st_size
                    info.mode = 0o444
                    with path.open("rb") as source:
                        tar.addfile(info, source)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheels", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if os.geteuid() == 0:
        parser.error("Build the archive as a regular user")
    build(args.wheels, args.output)


if __name__ == "__main__":
    main()
