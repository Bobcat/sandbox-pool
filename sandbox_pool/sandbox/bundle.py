"""Verify pinned runtime assets and prepare OCI bundles for sandbox jobs."""

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import tarfile

from ..profiles import CHECK_GUEST, PROFILES, mp3


RUNTIME_HASHES = {
    "runsc": "dd4eb307fa9af2954ab8995fdbbfaa52b598b226f5ab30b2bcf33eaa37df58a2",
    "containerd-shim-runsc-v1": "e23567f7629a4fc29522bf7f3ba409f2ea975bbf18458af5c3f6fa6cdfebd6eb",
    "gvisor-bin/checkpointgofer": "c58ec98f1a5a9f553944e1ebe0343b0c0072c8ba3bf710488c4815fff2b95712",
    "gvisor-bin/gvisor-proc-umounter": "b3bbbaef5ddc62084e5febd19d3acca14f3d42b2a25d8552fb40def699467019",
    "gvisor-bin/gvisor_sentry": "68c68456240ae23d8a1ed8cfc38c2036974beab4ad72ee379000c6f0f60ce467",
    "gvisor-bin/gvisor-sentry-prewarmer": "f042cd65806680fd109d18d588c52a97c4f56eb4270d3b2033dce74e6049e672",
    "gvisor-bin/runsc-fd-parking": "03af90d07ea466c10ecc3e3ba839b2a59540959dd3286aea3886917cba850c11",
    "gvisor-bin/runsc-metric-server": "bc7fa9a2340c2727253830dcfbac8443dd91d0dfb900ba856c4b0ddf6eccf532",
    "gvisor-bin/runsc-netgofer": "6c6c315a300d6b0f45ea6878dfc99792d9bb7e90c9d48f4fedc28118f2773211",
}
IMAGE_HASHES = {
    "lib/x86_64-linux-gnu/libc.so.6": "097407f53c91508039447fce0de01efeb60360abaa6508a47ec9023ff1d63514",
    "lib/x86_64-linux-gnu/libexpat.so.1": "6bdc76c89ac6c39e0592f6597bc47413449ebedf9b66d05398b1e0855ab6f0ee",
    "lib/x86_64-linux-gnu/libm.so.6": "9f251faba7797b5ff70da47a84169d1d1d3f31516660f55cf301bb5647222416",
    "lib/x86_64-linux-gnu/libz.so.1": "f61677c7bdb7c2aa2a243ea781bfd16afcb361cede7b4ef76127a9d8eb9a5242",
    "lib64/ld-linux-x86-64.so.2": "bc3a160bc03c5b3d03f8eefada00cc99cb9dee5b0c1057565551b667e087df64",
    "usr/bin/python3.12": "6aadb2fdb67d93edade833a074619e6be6b060d25ef47b0cebb6f0aa952bd410",
    "usr/lib/python3.12/encodings/__init__.py": "78c4744d407690f321565488710b5aaf6486b5afa8d185637aa1e7633ab59cd8",
    "usr/lib/python3.12/encodings/aliases.py": "6fdcc49ba23a0203ae6cf28e608f8e6297d7c4d77d52e651db3cb49b9564c6d2",
    "usr/lib/python3.12/encodings/ascii.py": "578aa1173f7cc60dad2895071287fe6182bd14787b3fbf47a6c7983dfe3675e3",
    "usr/lib/python3.12/encodings/utf_8.py": "ba0cac060269583523ca9506473a755203037c57d466a11aa89a30a5f6756f3d",
    "usr/lib/python3.12/os.py": "316d1b7307fd851bded3423c9d437e0a383c725d993f0fcff2e8b749fe560b62",
}
BASH_IMAGE_HASHES = {
    "usr/bin/bash": "bc5945feb8bd26203ebfafea5ce1878bb2e32cb8fb50ab7ae395cfb1e1aaaef1",
    "usr/bin/awk": "9150b42e78b22231bd83131e1db2530a7a7fa0677e189ac7c5cc1520c42c9e88",
    "usr/bin/cat": "0d5c6788b9e87eb2f6672ae7dd1fb1fc9e4d13b930d988f28e4c040ff5b79c19",
    "usr/bin/grep": "20a35a4c18f2fe9e6305c1cbf866b9c0fcc3f957132ae66028c99ec353bb0a80",
    "usr/bin/head": "2f990e7472d0c4dc6826c4afd827c61288d8a7f5e12debe8b116a99eeab7b83e",
    "usr/bin/sed": "23f70dd6496d75419823039e1cebf95a2fd0508c6dfec72ac2352f7e08391dd5",
    "usr/bin/tail": "03806be6481b4232405b9a16cb6d2a615977f12b2fd49fc6eabcefc6c6abbbdc",
    "usr/bin/wc": "9005273a966c875547a4317288bdd92e7b2aa49ad86bc9978121242106405e6b",
    "lib/x86_64-linux-gnu/libacl.so.1": "1f5247285409ec89990e9fe384d78dfb2ae6ec8e210a2657073babc8d6b7e54f",
    "lib/x86_64-linux-gnu/libgmp.so.10": "0ccdfb6d6f5c039465f6d002cf7e4c072d48ac6a2cffc8dd6c748dec31592804",
    "lib/x86_64-linux-gnu/libmpfr.so.6": "2156351fa3dedd04a7381c6ac7a8a26efa2d6fb08b80f8a2d644ccdd653710ae",
    "lib/x86_64-linux-gnu/libpcre2-8.so.0": "6075a70c30fd7216b9214ae50f2def0ce835092b034088ed9bd64c6a376c740f",
    "lib/x86_64-linux-gnu/libselinux.so.1": "0ec0843463f90e227b0e138e1f379774f50b5514bd7f5dbd4c8a87aca0aa6670",
    "lib/x86_64-linux-gnu/libsigsegv.so.2": "deb2b527b15164aba628af4279dadc9a86d8870b7e5adb9cbcd24de44110c3b7",
}
PYTHON_LIBS_NAME = "python-libs.tar"
PYTHON_LIBS_SHA256 = "8869e6d027e6140a771f563cb38b17a8689769d5df6735262a787a28ee3d0417"
# Bash and awk also link against these two libraries in the pinned archive.
BASH_ARCHIVE_LIBS = frozenset({
    "lib/x86_64-linux-gnu/libtinfo.so.6",
    "lib/x86_64-linux-gnu/libreadline.so.8",
})


def trusted_file(path: Path) -> None:
    if not path.is_absolute():
        raise RuntimeError("Profile asset must be an absolute root-owned path")
    for candidate in (path, *path.parents):
        info = candidate.lstat()
        expected = stat.S_ISREG if candidate == path else stat.S_ISDIR
        if not expected(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
            raise RuntimeError("Pool assets must be root-owned and not writable by the service")


def verify_assets(assets: Path) -> None:
    trusted_file(assets / "launcher.pyz")
    trusted_file(assets / "host-net.txt")
    for folder, pins in (("runtime", RUNTIME_HASHES), ("image", IMAGE_HASHES)):
        for name, digest in pins.items():
            path = assets / folder / name
            trusted_file(path)
            if folder == "runtime" and not os.access(path, os.X_OK, effective_ids=True):
                raise RuntimeError(f"Pinned runtime is not executable: {name}")
            with path.open("rb") as asset:
                if hashlib.file_digest(asset, "sha256").hexdigest() != digest:
                    raise RuntimeError(f"Pinned asset does not match: {folder}/{name}")


def verify_profile_assets(assets: Path) -> None:
    path = assets / PYTHON_LIBS_NAME
    trusted_file(path)
    with path.open("rb") as archive:
        if hashlib.file_digest(archive, "sha256").hexdigest() != PYTHON_LIBS_SHA256:
            raise RuntimeError("Pinned Python library archive does not match")
    for name, digest in {**BASH_IMAGE_HASHES, "ffprobe": mp3.FFPROBE_SHA256}.items():
        path = assets / name if name == "ffprobe" else assets / "image" / name
        trusted_file(path)
        with path.open("rb") as asset:
            if hashlib.file_digest(asset, "sha256").hexdigest() != digest:
                raise RuntimeError(f"Pinned profile asset does not match: {name}")


def _stage_archive_libs(archive: Path, root: Path, *, only: frozenset[str] | None = None) -> None:
    missing = set(only or ())
    with tarfile.open(archive, "r:") as tar:
        for member in tar:
            if only is not None and member.name not in only:
                continue
            path = PurePosixPath(member.name)
            if (member.type != tarfile.REGTYPE or path.is_absolute() or ".." in path.parts
                    or str(path) != member.name or member.name in IMAGE_HASHES or member.name in BASH_IMAGE_HASHES
                    or not member.name.startswith(("usr/lib/python3.12/", "lib/x86_64-linux-gnu/"))):
                raise RuntimeError("Unexpected entry in the pinned Python library archive")
            target = root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            with tar.extractfile(member) as source, target.open("xb") as dest:
                shutil.copyfileobj(source, dest)
            target.chmod(0o444)
            missing.discard(member.name)
    if missing:
        raise RuntimeError("Missing required libraries in the pinned archive")


def runtime_command(assets: Path, work: Path) -> list[str]:
    return [str(assets / "runtime/runsc"), f"--root={work / 'state'}", "--network=none",
            "--platform=systrap", "--gvisor-marker-file", "--ignore-cgroups", "--directfs=false"]


def stage_bundle(assets: Path, work: Path, profile_name: str) -> None:
    root = work / "rootfs"
    profile = PROFILES[profile_name]
    files = (*IMAGE_HASHES, *BASH_IMAGE_HASHES) if profile_name == "bash" else IMAGE_HASHES
    for name in files:
        source = assets / "image" / name
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        target.chmod(0o555 if name.startswith(("usr/bin/", "lib")) else 0o444)
    if profile_name == "python":
        _stage_archive_libs(assets / PYTHON_LIBS_NAME, root)
    if profile_name == "bash":
        _stage_archive_libs(assets / PYTHON_LIBS_NAME, root, only=BASH_ARCHIVE_LIBS)
    if profile_name == "mp3":
        executable = root / "usr/bin/ffprobe"
        shutil.copyfile(assets / "ffprobe", executable)
        executable.chmod(0o555)
    # CPython checks for this directory before starting every guest entry point.
    # Minimal profiles need the directory even when they load no extensions.
    (root / "usr/lib/python3.12/lib-dynload").mkdir(parents=True, exist_ok=True)
    for directory in ("proc", "tmp", "dev"):
        (root / directory).mkdir()
    script = root / "entrypoint.py"
    script.write_text(CHECK_GUEST + profile.guest)
    script.chmod(0o444)
    for path in (root, *root.rglob("*")):
        if path.is_dir():
            path.chmod(0o755)
    env = ["LC_ALL=C"]
    if profile_name == "python":
        env.extend(("OPENBLAS_NUM_THREADS=1", "OMP_NUM_THREADS=1"))
    config = {
        "ociVersion": "1.1.0",
        "root": {"path": "rootfs", "readonly": True},
        "process": {
            "terminal": False, "user": {"uid": 65534, "gid": 65534},
            "args": ["/usr/bin/python3.12", "-I", "-B", "-S", "/entrypoint.py"],
            "cwd": "/", "env": env, "noNewPrivileges": True,
            "capabilities": {key: [] for key in ("bounding", "effective", "inheritable", "permitted", "ambient")},
        },
        "mounts": [
            {"destination": "/proc", "type": "proc", "source": "proc", "options": ["nosuid", "nodev", "noexec"]},
            {"destination": "/tmp", "type": "tmpfs", "source": "tmpfs",
             "options": ["size=256k", "mode=1777", "nosuid", "nodev", "noexec"]},
        ],
        "linux": {"namespaces": [{"type": kind} for kind in ("pid", "network", "ipc", "uts", "mount")]},
    }
    (work / "config.json").write_text(json.dumps(config))
