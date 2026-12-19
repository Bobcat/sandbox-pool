# Sandbox Pool design

Status: proposed, 18 December 2026

Sandbox Pool grew out of OmniChat's local gVisor runner. It takes over
admission, execution and cleanup so several applications can share one
pool.

OmniChat is the first client and initially runs beside the pool on dc2. It
owns conversations, file access and tool selection. The job contract should
also support a pool running on a separate machine.

## Current runner

OmniChat waits for the runner until the tool deadline. A client-wide lock
and a serial listener limit Python, Bash, CSV creation and CSV inspection
to one shared slot. A per-reply lock also keeps a reply's jobs in order.
Each call runs in a fresh gVisor sandbox. MP3 inspection has its own
listener.

The reference implementation is [OmniChat main at `5d825cd`](https://github.com/Bobcat/omni-chat/tree/5d825cd4ff5855439d2fa588094ff75228178d7b).
See the [client](https://github.com/Bobcat/omni-chat/blob/5d825cd4ff5855439d2fa588094ff75228178d7b/app/upstreams/runner/client.py#L91)
and the [launcher](https://github.com/Bobcat/omni-chat/blob/5d825cd4ff5855439d2fa588094ff75228178d7b/runner/launcher.py#L304).

## Connection and ownership

The diagram shows the first integration, with OmniChat and the pool on one host.

```mermaid
flowchart LR
    Browser --> App[OmniChat]
    App -->|Authenticated Unix socket| Queue[Sandbox Pool admission]
    Queue --> Launcher[Launcher]
    Launcher --> Guest[Fresh gVisor sandbox]
    Guest -->|Output and status| Launcher
    Launcher -->|Result after cleanup| App
```

On one host, the pool listens on a Unix socket. It grants access to
configured client accounts. Linux supplies the peer credentials that each
side verifies. One connection carries one job. The client sends a bounded
header with its run ID, profile, deadline, scheduling key, access class
and declared input size. The pool checks that the verified client account
may request the class. The client streams file bytes after admission.
Run IDs and receipts are scoped to the client account. Python, Bash, CSV
and MP3 inspection use the same socket. A pool on a separate machine can
use an authenticated network transport for the same jobs and results.

Define each profile's guest entry point, arguments, pinned image, input
mounts and resource limits together. The launcher applies the common
gVisor isolation and cleanup checks to every profile. Bash starts directly
in the guest with its own profile. The fixed CSV inspection script uses a
small image with only its required runtime and dependencies.

OmniChat checks that each input belongs to the requesting chat. The pool
receives bytes, and chooses the sandbox paths. OmniChat owns chat history and
publishes any downloads after checking ownership again.

### Deadlines

OmniChat sends the tool or upload deadline in UTC Unix milliseconds. It
keeps its original monotonic deadline and closes the socket if that
deadline passes. The pool owns queue admission when OmniChat switches in
phase 2.

The pool rejects expired deadlines and deadlines too far in the future
for the profile. It converts the accepted UTC deadline to its own monotonic
clock once on receipt. The pool caps queue wait and guest runtime separately.

Before admitting a job, check that enough time remains for input transfer,
startup, the profile's minimum useful runtime, cleanup and delivery of the
result. Return `not_admitted: expired` if that time is gone. Recheck the
budget for the remaining steps before launch. Cap execution at the smaller
of the profile's runtime limit and the time left after reserving cleanup and
result delivery. Release the slot after cleanup. Across two hosts,
synchronize clocks using NTP and account for clock skew at admission.

## Scheduling and isolation

Each client supplies a `fairness_key` scoped to its authenticated client
identity. OmniChat derives the key from the server-side guest ID, so all
chats in one browser profile count as one guest. OmniChat controls the key
and keeps it out of browser requests and model tool arguments.

The pool keeps one bounded queue for all profiles with FIFO order within
each key. It rotates between eligible keys. With two slots, a guest waiting
for their first slot gets priority over a guest with a job already running.
A guest can use the second slot while nobody else is waiting. Jobs finish
or reach their limit before another job takes the slot. For example, if A
has both slots and B arrives, B gets the first freed slot ahead of A's next
job.

Start with one queued job per key and eight total. A full queue returns
`not_admitted: queue_full`. The pool watches queued connections for closure
and bounds the time and concurrent connections used for reading headers.
Waiting jobs hold bounded headers. The pool reserves input bytes before
admitting a job, enforces per-profile and total byte limits during transfer,
and discards partial input on expiry or disconnect.

Before connecting a second client, configure pool-side quotas per authenticated
account for pending jobs, active slots, input bytes and receipts. Check the
quotas before reserving capacity. Keep enough queue and slot capacity for
existing clients under contention. Verify with a second account using many
scheduling keys and a slow input transfer. Check that the pool rejects a
class the account lacks permission to use.

OmniChat keeps its per-reply attempt budget. The pool starts with one
slot total and starts a fresh gVisor sandbox for each job. The slot stays
occupied through cleanup. Before enabling two slots, verify the host budget
and the worst-case combination of profile limits. The sum of those maxima,
plus room for the launcher, must fit within the systemd unit's memory, CPU
and process limits. For example, two Python jobs under the current per-job
limits could need 4 GiB, 400% CPU and 112 tasks before launcher overhead.
The current unit allows 3 GiB, 225% CPU and 128 tasks. Set the per-job and
unit limits together with the startup checks.

Before enabling a second slot, assign each slot a disjoint range of host
UIDs and GIDs. Verify both jobs' mappings even when they use the same
profile. The slot and its range can be reused after verified cleanup.

Disconnect removes a queued job or cancels the running sandbox for that
connection. A slot becomes free after the launcher reaps the process, empties
its cgroup and removes its staging data. If cleanup cannot be confirmed,
stop admission and restart the unit. This interrupts sibling jobs and drops
the queue. Return a distinct restart status while connections are still
usable. Log the restart and reconcile all run state before accepting work.

## Output

Return execution status, the actual guest exit code when available, stdout
and stderr previews, per-stream truncation flags and a stop reason. Use
separate guest streams and carry the exit code in the supervisor's outcome
record. Keep launcher and runtime diagnostics on their own channel. Log
run IDs, statuses and timings. Keep raw guest output out of operational logs.

Start with a combined hard stop at 64 KiB of raw output bytes. Keep draining
under that cap once a preview is full. If the hard cap stops the job, return
the available previews and the stop reason. Keep partial output on failure.

Decode each stream independently. Replace invalid UTF-8 and escape control
characters other than whitespace used for text layout. Cap the resulting
UTF-8 text at 16 KiB for stdout and 4 KiB for stderr. Cut at character
boundaries. For truncated stderr, keep the start and end with a gap marker
inside the cap, so the final error can survive a long warning stream. Size
the client frame limit for the bounded previews, JSON escaping and metadata.
Record queue wait, execution and cleanup time separately.

### Files and temporary reads

Keep output files in the sandbox. The trusted supervisor ends and reaps
all workload processes before starting a separate collector under its own
UID. The collector gets a read-only view of the job's output directory and
its own output channel. Workload processes never have access to that channel.

The collector streams regular files and rejects links, special files and
invalid names. Only the isolated collector opens guest-created filesystem
entries. The launcher checks the frames, including a flat display name with
a bounded length and without path separators or control characters, logical
file size, total bytes and file count. A bad frame rejects the file output.

Validate content in a fresh sandbox profile after collection. Reserve time
for collection and validation at admission. Use the same job slot and
deadline for both, with one sandbox active at a time. Deliver approved files
after cleanup. OmniChat checks ownership and serves them as attachments with
`nosniff`. It owns download access and retention.

For longer text, return a bounded copy to the client for read-back. OmniChat
keeps the copy in memory for the reply, with a fallback expiry if the reply
is abandoned. The preview can mark a gap between the first and last lines.
Output remains untrusted data. A shared Bash and Python workspace is a
later option. It would reserve a slot for the whole reply, including the
time between calls.

## Implementation phases

Record the rollback for each phase. If the state format changes, stop
admission and settle jobs before backing up the idle runner state. Restore
that state with the prior build and config for rollback. Reconcile receipts
before reopening admission. Verify that the previous release starts with
its matching state layout.

### 1. Build the pool

Build one Unix socket, one bounded queue and one execution slot. Use the
common job header and UTC deadline for all profiles. Reuse the verified
gVisor setup, pinned assets and teardown checks from OmniChat. Keep the
new pool's state directory separate from the existing runner's state.
Return the guest's exit code when available. Put the fixed calculation
that prints `385` in the test suite as a smoke test of the ordinary Python
profile.

**Acceptance.** Run Python, Bash, CSV inspection and MP3 inspection through
the same socket. Verify that Bash returns its actual exit code and that
CSV inspection runs with its minimal image. Check that the fixed calculation
returns `385` and that an MP3 job waits while Bash holds the slot. Test A/B
ordering, multiple chats per guest, equal keys from different clients and
the queue bounds. Check peer identity, input isolation, disconnect while
queued or streaming input, timeout, cancellation and restart recovery.
Verify deadline refusal at admission and before launch. Test a wall clock
step around receipt.

### 2. Connect OmniChat

Route all local sandbox jobs through the pool client. Remove the app's
runner admission locks, separate MP3 connection and Bash's Python wrapper
when switching over. Drain and stop the existing launcher during cutover.
Keep its prior build, configuration and idle state for rollback.

**Acceptance.** Verify tool calls, CSV uploads and MP3 uploads through
OmniChat. Check that queue overflow and restart produce clear errors.
Exercise rollback with the pool stopped and verify that the previous
launcher starts with its own state. After parity is confirmed, retire the
old launcher, both of its sockets and its runner-only tests in a separate
PR.

If a second slot is needed, measure two jobs beside the loaded models on
dc2 and verify the aggregate limits and startup checks. Run two Python
jobs concurrently and verify disjoint host UID and GID mappings and input
isolation. Cancel one job and check that the other can finish. Exercise
cleanup failure with a sibling active and restart with jobs waiting before
enabling two slots in normal use.

### 3. Return structured output

Extend the job result with bounded stdout and stderr, partial output on
failure and truncation status. Record queue, execution and cleanup timings.

**Acceptance.** Test failure after a print, exit codes 40 and 41 and
stopped execution. Check that a final exception survives warnings above
the stderr preview limit. Check the byte caps with multibyte text, invalid
UTF-8 and escaped control characters and verify that the client accepts the
encoded frame. Check stream separation and journal output.

### 4. Add file output and temporary reads

Let approved tool jobs return files through the pool. Add bounded read-back
of longer output when a task needs it. Keep chat download authorization in
OmniChat.

**Acceptance.** Test file isolation across chats and guests. Verify that
collection waits for workload teardown when a workload process is still
alive. Verify the launcher rejects malformed frames, including invalid
names, and test files beyond type, byte or count limits. Check validation within the
original deadline, publication after cleanup and attachment headers.
Exercise expiry, cancellation and restart during publication.

### 5. Prepare public use

Keep execution and uploads local until the public rollout passes its own
security review. For a two-slot pool, allow public jobs to occupy at most
one slot. Keep the public queue cap below the total queue cap. The trusted
client requests the local or public class within its pool-side permissions.
Give each class its own receipt quota. Define how a temporary chat handles
uploads, generated files and text derived from them.

**Acceptance.** Flood the public queue with new guest IDs and exhaust its
receipt budget. Verify that local work can still queue and start. Check
what survives a closed tab, an expired session and an interrupted upload.
Verify the entire storage path if the public profile promises that upload
bytes stay off host disks.

Measure first-call overhead and workspace demand before adding warm spares or
leases. Spares count against host capacity. A lease gets a reply deadline and
cleanup on completion, cancellation or expiry. Keep gVisor as the first
backend while measuring the cost of those changes.
