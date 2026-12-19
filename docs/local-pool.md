# Local Sandbox Pool service

Phase 1 provides `deploy/sandbox-pool.service` and the local Unix socket
contract. The service uses the verified gVisor runtime and pinned assets
from the OmniChat runner at `5d825cd`. The current OmniChat client switches
to the new contract in phase 2.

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

The systemd unit expects a dedicated `sandbox-pool` account with its own
65,536 subordinate UIDs and GIDs and no supplementary groups. Set
`SANDBOX_POOL_APP_UID` in the root-owned `/etc/sandbox-pool.conf` to the
non-root UID that runs OmniChat. Install the zipapp as
`/usr/local/lib/sandbox-pool/launcher.pyz` with the pinned `runtime/`,
`image/`, `python-libs.tar` and MP3-only `ffprobe` from the verified
OmniChat build. Capture the host network namespace marker with
`readlink /proc/self/ns/net` into `host-net.txt` before starting the unit.
The launcher checks the ownership and hashes before binding the socket.

On dc2, stop the old launcher and verify its jobs are gone before starting
the pool. From the configured app account, run the fixed workloads with
`python3 -B -m tests.live_smoke`. This checks the actual guest results,
including Bash stderr and nonzero exit codes. The automated socket tests
use a test executor. They can run while the old service is active.

## Local socket contract

Connect to `/run/sandbox-pool/pool.sock`. Both sides check the peer UID.
Frames carry a four-byte network-order length followed by a UTF-8 JSON
object. Each connection carries one job. Send a random 32-character
lowercase hex `run_id`, a `profile`, `deadline_utc_ms` in Unix milliseconds,
a `fairness_key`, `access` set to `local` and an `input_size` in bytes.
Add a `program` string for the `python` or `bash` profile. Both accept
an optional CSV input. The `csv` and `mp3` inspection profiles require a
file and use their fixed entry points. The client keeps its own monotonic
deadline.

Wait for the `admitted` status before sending exactly `input_size` raw bytes.
A `not_admitted` reply carries a reason such as `expired` or `queue_full`.
The final frame arrives after cleanup and includes the same run ID. Python
and Bash return bounded stdout and stderr, truncation flags, the exit code
when available and a stop reason. CSV inspection returns row and column
counts. MP3 inspection returns the duration in milliseconds. Close the
socket to cancel a job. Each request uses a fresh ID. A lost connection
after admission is reported to the caller.
