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

The systemd unit expects a dedicated `sandbox-pool` account with its own
65,536 subordinate UIDs and GIDs and no supplementary groups. Set
`SANDBOX_POOL_APP_UID` in the root-owned `/etc/sandbox-pool.conf` to the
non-root UID that runs OmniChat. Install the zipapp as
`/usr/local/lib/sandbox-pool/launcher.pyz` with the pinned `runtime/`,
`image/`, `python-libs.tar` and MP3-only `ffprobe` from the verified
OmniChat build. Capture the host network namespace marker with
`readlink /proc/self/ns/net` into `host-net.txt` before starting the unit.
The launcher checks the ownership and hashes before binding the socket.

## Staging and upgrades

Upgrade the launcher, unit and OmniChat client together. Drain jobs and
stop new requests first. Let the previous pool recover any entries in
`/var/lib/sandbox-pool/runs` before switching. The new launcher refuses
nonempty legacy staging. A mixed installation rejects jobs. For rollback,
keep traffic stopped until both sides use the same protocol again.

The unit mounts private `noswap` tmpfs filesystems at `/var/tmp` (160 MiB)
and `/tmp` (16 MiB). The first holds one job under
`/var/tmp/sandbox-pool/<run_id>`, including its program, input and
RootlessKit state. The second covers helper temporary files. Inside the
guest runtime, the existing private tmpfs mounts and cgroup limits still
apply. Output travels through bounded pipes and the client socket.

The launcher checks the mounts, swap limit, core limits and dump filter
at startup and before each admission. A failed check stops admission.
Only the lock and empty pending markers need persistent state. The
journal can retain job IDs, profiles, outcomes, timings and setup phases.
After a restart the pool reconciles pending IDs and cgroups even if the
previous mount has disappeared.

Before enabling Temporary Chat, verify the installed unit in isolation.
Inspect its mount namespace and trace synthetic markers through program
and file transfers, guest scratch, results, cancellation and a forced
restart. Check writes as they happen, including temporary files, swap,
the journal and crash collectors. Linux can pass a core to a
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

The first suite checks real guest results, including the combined output
cap, partial output on a guest exception and a 1 MiB CSV with a 26-second
budget on the idle pool. Record `execution_ms` for that CSV. Runtime
components share the guest's stderr pipe. The Bash exit and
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
verify that MP3 queues behind an active code job.

## Local socket contract

Connect to `/run/sandbox-pool/pool.sock`. Both sides check the peer UID.
Frames carry a four-byte network-order length followed by a UTF-8 JSON
object. Each connection carries one job. Send a random 32-character
lowercase hex `run_id`, a `profile`, `timeout_ms` from 0 to 300,000,
a `fairness_key`, `access` set to `local`, `storage` set to `volatile-v1`,
and byte counts `program_size` and `input_size`. The header is limited to
1,024 bytes. Python and Bash require 1 to 4,096 bytes of UTF-8 code and
accept an optional CSV. The fixed CSV and MP3 inspections require a file
and a zero program length. Send the remaining time just
before writing the header. The pool starts that budget on receipt.
The client closes the connection when its own monotonic deadline passes.

Allow 25,000 ms at execution start to give a job the full 13 seconds
for sandbox setup and execution, 11 seconds for stopping and cleanup,
and 1 second for reply delivery. Add the expected queue and input
transfer time when setting the client deadline. For example, a client
that allows the full 20-second queue wait needs 45 seconds plus time to
transfer the input. If less than 13,000 ms remain at admission, the
pool replies with `not_admitted: expired`. That threshold covers 11
seconds for stopping and cleanup, 1 second for delivery and at least
1 second for setup and execution.

Require an admission frame containing exactly the original `run_id`,
`status` set to `admitted` and `storage` set to `volatile-v1`. On that same
socket, send exactly `program_size` raw bytes followed by `input_size`
raw bytes. Both transfers share the upload deadline. Close the socket
without sending content if admission is missing or incompatible.
A `not_admitted` reply carries a reason such as `expired` or `queue_full`.
Invalid jobs with a valid `run_id` receive `not_admitted: invalid`.
The final frame arrives after cleanup and includes the same run ID. Python
and Bash return bounded stdout and stderr, truncation flags, the exit code
when available and a stop reason. A host signal or cgroup memory kill
returns a failed result with reason `killed` or `memory_limit`. These
results carry no output or guest exit code. CSV inspection returns row
and column counts. MP3 inspection returns the duration in milliseconds.
Close the socket to cancel a job. Each request uses a fresh ID. A lost
connection after admission is reported to the caller.
