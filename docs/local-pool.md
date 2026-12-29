# Local Sandbox Pool service

Sandbox Pool runs gVisor jobs using pinned assets and a local Unix socket.

## Build and verification

Run the protocol and recovery tests with Python 3.12.

```bash
python3 -B -m unittest discover -s tests -v
```

Build the zipapp from a directory that contains only the `sandbox_pool`
package. For a test build, use a temporary directory.

```bash
build_dir=$(mktemp -d)
mkdir "$build_dir/src"
cp -R sandbox_pool "$build_dir/src/"
python3 -B -m zipapp "$build_dir/src" -m sandbox_pool.launcher:main -o "$build_dir/launcher.pyz"
```

Stage the Bash files from the [pinned Ubuntu packages](../sandbox_pool/python-system-packages.lock)
as a regular user. Run this from the repository root with the same
`build_dir`. The script copies the contents of each binary and shared
library under its guest path.

```bash
/usr/bin/python3 -B - "$build_dir/image" <<'PYTHON'
import hashlib
from pathlib import Path
import sys
from sandbox_pool.sandbox.bundle import BASH_IMAGE_HASHES, trusted_file

for name, digest in BASH_IMAGE_HASHES.items():
    source = (Path("/") / name).resolve(strict=True)
    trusted_file(source)
    data = source.read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise SystemExit(f"Unexpected Bash asset: {source}")
    target = Path(sys.argv[1]) / name
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("xb") as out:
        out.write(data)
PYTHON
```

Install these files alongside the base image as root-owned regular files
with mode `0444`. The `python-libs.tar` archive includes NumPy, pandas
and pypdf. It also supplies `libcrypto.so.3` for `sort` and the Bash and
awk terminal libraries.

A rebuild requires the exact versions in
[`python-system-packages.lock`](../sandbox_pool/python-system-packages.lock),
including the Ubuntu patch level of Python 3.12. On a host with newer
packages, reuse a verified archive that matches the launcher’s
`PYTHON_LIBS_SHA256`. If none is available, run the following commands
as a regular user on a build host with the pinned versions.

```bash
python3 -m pip download --only-binary=:all: --no-deps --require-hashes \
    -r sandbox_pool/python-packages.lock -d "$build_dir/wheels"
python3 -B -m sandbox_pool.build_python_image "$build_dir/wheels" "$build_dir/python-libs.tar"
sha256sum "$build_dir/python-libs.tar"
```

Check the digest against `PYTHON_LIBS_SHA256` in
[`bundle.py`](../sandbox_pool/sandbox/bundle.py). Install the matching
launcher and archive together. Run the live checks before advertising a
new library or command in OmniChat.

The systemd unit expects a dedicated `sandbox-pool` account with its own
65,536 subordinate UIDs and GIDs and no supplementary groups. Set
`SANDBOX_POOL_APP_UID` in the root-owned `/etc/sandbox-pool.conf` to the
non-root UID that runs OmniChat. Install the zipapp as
`/usr/local/lib/sandbox-pool/launcher.pyz` with the pinned `runtime/`,
`image/` and `python-libs.tar` from the verified OmniChat build.
Capture the host network namespace marker with
`readlink /proc/self/ns/net` into `host-net.txt` before starting the unit.
The launcher checks the ownership and hashes before binding the socket.

## Staging and upgrades

Upgrade the launcher, unit and OmniChat client together. Drain jobs and
stop new requests first. Install the v2 pool and run the live checks
before starting the v2 client. Version 1 cannot exchange jobs with
version 2, even if the client disables the chat mount.
Let the previous pool recover any entries in
`/var/lib/sandbox-pool/runs` before switching. The new launcher refuses
nonempty legacy staging. A mixed installation rejects jobs. For rollback,
keep traffic stopped until both sides use the same protocol again.

Keep the installed `ffprobe` for rollback until the new launcher and
OmniChat client pass the live checks. Then remove it from the asset
directory. The previous launcher requires it at startup.

The unit mounts private `noswap` tmpfs filesystems at `/var/tmp` (160 MiB)
and `/tmp` (16 MiB). The first holds one job under
`/var/tmp/sandbox-pool/<run_id>`, including its program, optional chat,
incoming and outgoing file records and RootlessKit state. Before admission, the pool
reserves room for the declared request, the largest permitted file reply
and 16 MiB for control files. The second mount covers helper temporary
files. Guest files use separate mounts inside the job's cgroup.

The launcher checks the mounts, swap limit, core limits and dump filter
at startup and before each admission. A failed check stops admission.
Only the lock and empty pending markers need persistent state. The
journal can retain job IDs, profiles, outcomes, timings and setup phases.
After a restart the pool reconciles pending IDs and cgroups even if the
previous mount has disappeared.

Before enabling Temporary Chat, verify the installed unit in isolation.
Inspect its mount namespace and trace synthetic markers through program
transfer, guest scratch, results, cancellation and a forced restart.
Check temporary files, swap, the journal and crash collectors as the job
runs. Linux can pass a core to a
[pipe handler](https://man7.org/linux/man-pages/man5/core.5.html)
despite a zero core size limit. Verify the host handler separately.
The storage declaration covers pool staging. It cannot certify the
host's crash collector, backups or the client's own storage.

## Live verification

From the configured app account, run both suites on an idle pool before
connecting OmniChat. The lifecycle suite interrupts a running test job.

```bash
python3 -B -m tests.live_smoke
sudo -v
python3 -B -m tests.live_smoke --lifecycle
```

The first suite checks a full 8 MiB read-only chat beside a 64 MiB
upload called `chat.json` in both profiles. It checks that a subsequent
job without a chat sees no file at `/chat.json`.
It exercises all 25 additional Bash utilities in guest
`/tmp/`, including recursive globs and a JSON query. It checks Python
libraries, PDF text extraction, scratch isolation, the combined output
cap and partial output on a guest exception. It passes Bash output into
Python and checks input permissions, file bytes, modification times,
deletions and rejection of links, invalid names and oversized replacements.
Runtime components share the guest's stderr pipe. The Bash exit and
Python timeout cases require that only the expected guest stderr is
returned. Setup failures, host signals and cgroup memory kills return
only a failure reason. A separate runtime diagnostics channel remains
an open item.

The second suite checks disconnect cleanup, restarts the service by
killing its main process during a verified guest run, and checks the
job's cgroup memory limit. It verifies removal of the cgroup, staging and
pending marker. Check the service journal for `job=<id> recovered`
followed by `Sandbox Pool ready` after the forced crash. Record
`cleanup_ms` for the output stop, timeout and memory-limit cases before
adjusting the ten-second cgroup cleanup allowance. The local socket tests
verify that Python and Bash share one queue.

### Local Bash evaluation

This evaluation build adds `bash_python` for local tests only. Keep the
regular OmniChat client on `bash` and `python`. The candidate combines the
verified Bash utilities and full Python archive in a 256 MiB image.
`python3` runs CPython 3.12 with NumPy, pandas and pypdf. OpenBLAS and
OpenMP default to one thread. Bash returns ordinary Python tracebacks
within the existing stderr limit.

After the live checks, run `sudo -v` and then `python3 -B -m tests.eval_bash`
as the app account while the pool is idle. The test reads the service
journal as the app account and uses `sudo -n -u sandbox-pool` to read
three counters in the private job cgroup. It checks imports, a matrix product, observed
memory and PID peaks, file access, replacement, tracebacks, output stops
and slot recovery. It then measures 30 runs each of `ls /input` in both
shells and package imports in both Python environments. For total time
and the pool's `queue_ms`, it reports the first sample separately and
the median and nearest-rank p95 of the remaining 29.

## Local socket contract

Connect to `/run/sandbox-pool/pool.sock`. Both sides check the peer UID.
Frames carry a four-byte network-order length followed by a UTF-8 JSON
object. Each connection carries one job. Send a random 32-character
lowercase hex `run_id`, a `profile` of `python`, `bash` or the local-only
`bash_python` evaluation profile, `timeout_ms` from
0 to 300,000, a `fairness_key`, `access` set to `local` or `public`, `storage` set to
`volatile-v2` and three integer byte counts.

- `program_size` counts UTF-8 program bytes.
- `files_size` includes file metadata. An empty tree uses zero.
- `chat_size` counts the separate `/chat.json` payload, up to 8,388,608 bytes.
  Zero means the file is absent. Send the field even when disabled.

The header accepts exactly these fields and at most 1,024 bytes.
All profiles accept 1 to 20,480 bytes (20 KiB) of UTF-8 code.
Programs must contain no NUL bytes and at least one non-whitespace
character. Send the remaining time just before writing the header.
The pool starts that budget on receipt. The client closes the connection
when its own monotonic deadline passes.

The authenticated OmniChat process chooses the access class and uses the
server-side guest ID as the fairness key. The pool runs one job at a
time. Both classes share a FIFO queue with eight places and one waiting job
per guest. Public jobs can fill up to seven places, leaving room for local
work. The same execution limits and isolation apply to both classes.

Allow 25,000 ms at execution start to give a job the full 13 seconds
for setup, execution and file collection, 11 seconds for stopping and
cleanup, and 1 second for reply delivery. Add the expected queue and
transfer time when setting the client deadline. For example, a client
that allows the full 20-second queue wait needs 45 seconds plus time to
transfer the program and files. If less than 13,000 ms remain at admission, the
pool replies with `not_admitted: expired`. That threshold covers 11
seconds for stopping and cleanup, 1 second for delivery and at least
1 second for setup and execution.

Require an admission frame containing exactly the original `run_id`,
`status` set to `admitted` and `storage` set to `volatile-v2`. On that same
socket, send exactly `program_size` raw bytes of code followed by
`files_size` bytes of [file records](#file-records) and `chat_size` bytes
of chat data, in that order. Close the socket without sending any payload
if admission is missing or incompatible.
A `not_admitted` reply carries a reason such as `expired` or `queue_full`.
Invalid jobs with a valid `run_id` receive `not_admitted: invalid`.
The final frame arrives after cleanup and includes the same run ID. Python
and Bash return bounded stdout and stderr, truncation flags, the exit code
when available and a stop reason. A host signal or cgroup memory kill
returns a failed result with reason `killed` or `memory_limit`. These
results carry no output or guest exit code.
Close the socket to cancel a job. Each request uses a fresh ID. A lost
connection after admission is reported to the caller.

### File records

Send parents before children. Each record starts with three big-endian
integers (`!Hiq` in Python), followed by the UTF-8 path and raw file bytes.

| Field | Type | Meaning |
| --- | --- | --- |
| Path length | Unsigned 16-bit | Number of UTF-8 bytes in the path |
| Data length | Signed 32-bit | File size, zero for an empty file, −1 for a directory |
| Modification time | Signed 64-bit | Nanoseconds since the Unix epoch |

Paths start with `input/` or `output/`. Omit the roots. Use unique paths
of at most 1,024 bytes with up to 16 components below the root. Each name
must pass [the path checks](../sandbox_pool/files.py). Count up to 256
entries and 64 MiB of file contents across both trees. The largest
encoded transfer is 67,374,592 bytes including names and headers.

Every `exited` result includes exactly one of the following fields,
regardless of the exit code.

- `files_size` gives the number of bytes immediately following the JSON
  frame. These records replace the entire output tree. Zero clears it.
- `files_error` reports `invalid_tree`, `quota` or `unreadable`. Keep the old
  output tree. The program's exit code and text previews still apply.

Count the returned output against the remaining allowance after inputs.
A stop, failure, refusal or incomplete transfer provides no replacement.
Never apply a partial reply.
