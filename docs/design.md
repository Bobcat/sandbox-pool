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
and declared input size. Before queueing, the pool checks that the
verified client account may request both the class and the profile. The
client streams file bytes after admission. Each client generates a fresh
random run ID per job. The pool scopes IDs to the client account and
refuses duplicate IDs among queued or active jobs. Each job returns its
result over its own connection. If that connection drops after or during
admission, the client reports the error and does not retry automatically.
Python, Bash, CSV and MP3 inspection use the same socket. A pool on a
separate machine can use an authenticated network transport for the same
jobs and results.

Define each profile's guest entry point, arguments, pinned image, input
mounts and resource limits together. Bash starts directly in the guest
with its own profile. The fixed CSV inspection script uses the same Python
version as the Python image and includes only its required dependencies.

Apply the same checks to every profile. The launcher verifies the pinned
Sentry executable, subordinate UID and GID mappings, job cgroup membership
and limits, network isolation and the read-only root. Before the workload
starts, a fixed probe inside gVisor checks for the gVisor marker, the
expected unprivileged UID and GID, zero effective capabilities and the
absence of home and GPU device mounts. The probe and the workload run
under the same sandbox restrictions. If any check fails, stop the job.

OmniChat checks that each input belongs to the requesting chat. The pool
receives bytes, and chooses the sandbox paths. OmniChat owns chat history and
publishes any downloads after checking ownership again.

### Deadlines

OmniChat sends the time left in the tool or upload budget as integer
milliseconds in `timeout_ms` just before writing the header. It keeps its
original monotonic deadline and closes the socket when that deadline
passes. The pool owns queue admission when OmniChat switches in phase 2.

The pool adds the received duration to its own monotonic clock once.
Queueing, upload, execution, cleanup and reply delivery share that budget.
The first local implementation accepts at most 300 seconds in the
header and caps queue wait and execution separately. The client deadline
also covers the time spent sending the header.

Before admitting a job, check that enough time remains for input transfer,
startup, the profile's minimum useful runtime, cleanup and delivery of the
result. Return `not_admitted: expired` if that time is gone. Recheck the
budget for the remaining steps before launch. Cap execution at the smaller
of the profile's runtime limit and the time left after reserving cleanup and
result delivery.

## Scheduling and isolation

Each client supplies a `fairness_key` scoped to its authenticated client
identity. OmniChat derives the key from the server-side guest ID, so all
chats in one browser profile count as one guest. OmniChat controls the key
and keeps it out of browser requests and model tool arguments.

With one slot, use one bounded FIFO queue for all profiles. Allow one
queued job per key and eight total. A full queue returns
`not_admitted: queue_full`. The pool watches queued connections for closure
and bounds the time and concurrent connections used for reading headers.
Waiting jobs hold bounded headers in memory. At admission, reserve input
bytes and write a durable pending marker before staging or launching.
Enforce per-profile and total byte limits during transfer and discard
partial input on expiry or disconnect.

With two slots, consider only jobs within their applicable slot and byte
limits. Prefer a key with fewer running jobs and break ties with the
oldest queued job. A guest can use both slots while nobody else is waiting.
If A has both slots and B arrives, B gets the first freed slot ahead of A's
next job. Running jobs finish or reach their limit before another job
takes the slot.

Before connecting a second client, configure quotas per authenticated
account for pending jobs, active slots and input bytes, plus allowed
classes and profiles. Check permissions before queueing and quotas before
reserving capacity. Keep enough queue and slot capacity for existing
clients under contention. Verify with a second account using many keys and
a slow upload. Confirm the pool refuses both an unauthorized class and an
unauthorized profile.

OmniChat keeps its per-reply attempt budget. The pool starts with one
slot total and starts a fresh gVisor sandbox for each job. The slot stays
occupied through cleanup and bounded result delivery. Before enabling two
slots, verify the host budget and the worst-case combination of profile
limits. The sum of those maxima, plus room for the launcher, must fit within
the systemd unit's memory, CPU and process limits. For example, two Python jobs under the current per-job
limits could need 4 GiB, 400% CPU and 112 tasks before launcher overhead.
The current unit allows 3 GiB, 225% CPU and 128 tasks. Set the per-job and
unit limits together with the startup checks.

Before enabling a second slot, assign each slot a disjoint range of host
UIDs and GIDs. Verify both jobs' mappings even when they use the same
profile. The slot and its range can be reused after verified cleanup.

Disconnect removes a queued job or cancels active work for that connection.
The launcher reaps the process, empties its cgroup and removes staging
before deleting the pending marker and sending a result. Only active jobs
need a durable marker. If cleanup cannot be confirmed, stop admission and
restart the unit. This interrupts sibling jobs and drops the queue. Return
a distinct restart status while connections are still usable. Recover all
pending jobs, cgroups and staging before accepting work.

## Output

Use one result format for Python and Bash. Return execution status, the
actual guest exit code when available, stdout and stderr previews,
per-stream truncation flags and a stop reason. Carry the exit code in
the supervisor's outcome record. A nonzero exit includes both available
previews. Report timeouts, cancellation and runtime failures independently
of the exit code. CSV and MP3 inspection return typed results from their
profiles. Keep launcher and runtime diagnostics on their own channel. Log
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

Mount a job-private, size-limited tmpfs as the guest's output directory.
The trusted supervisor ends and reaps all workload processes before
starting a collector in a fresh sandbox under its own UID. The collector
gets a read-only mount of the output directory and its own output channel.
Workload and collector processes run without effective capabilities.

The collector streams regular files and rejects links, special files and
invalid names. Only the isolated collector opens guest-created filesystem
entries. The launcher checks the frames, including a flat display name with
a bounded length and without path separators or control characters, logical
file size, total bytes and file count. A bad frame rejects the file output.

Validate content in a fresh sandbox profile after collection. Reserve time
for collection and validation at admission. Use the same job slot and
deadline for both, with one sandbox active at a time. Stage no output
files on the host filesystem outside the job's tmpfs. The launcher holds
approved bytes in memory within the per-job file byte limit until cleanup
and delivery. Include this reservation in the host memory budget and
release it on delivery, disconnect or expiry. A restart discards the
buffer and recovery removes any remaining mounts and staging. OmniChat
checks ownership and serves files as attachments with `nosniff`. It owns
download access and retention.

For longer text, return a bounded copy to the client for read-back using
the same decoding and escaping as the preview. OmniChat keeps the copy in
memory for the reply, with a fallback expiry if the reply is abandoned.
The preview can mark a gap between the first and last lines. Output remains
untrusted data. A shared Bash and Python workspace is a later option. It
would reserve a slot for the whole reply, including the time between calls.

## Implementation phases

Record the rollback for each phase. If the state format changes, stop
admission and settle jobs before backing up the idle runner state. Restore
that state with the prior build and config for rollback. Finish recovery
before reopening admission. Verify that the previous release starts with
its matching state layout.

### 1. Build the pool

Build one Unix socket, one bounded FIFO queue and one execution slot. Use
the common job header and relative timeout for all profiles. Reuse the verified
gVisor setup, pinned assets and teardown checks from OmniChat. Implement the
shared Python and Bash output format and typed inspection results. Run the
fixed calculation that prints `385` as a smoke test of the ordinary Python
profile.

Provision the pool with its own service account, subordinate UID and GID
ranges, systemd unit, state and runtime directories, and socket. Verify the
pool's identity and limits before it accepts jobs. On dc2, run pool jobs
only after the old launcher has drained and stopped. Use the cutover
window in phase 2 for tests that require dc2.

**Acceptance.** Run Python, Bash, CSV inspection and MP3 inspection through
the same socket. Verify that all four pass the common isolation checks.
Compare the small CSV image against recorded results for the same fixtures,
including a valid file, ragged rows, a BOM, quoted newlines, an oversized
field, 10,001 rows, 129 columns and invalid UTF-8. Phase 2 checks the
empty upload at the OmniChat API. Check that the fixed calculation
returns `385`. Cover MP3 waiting behind an active code job in the local
socket tests, and MP3 execution after cancellation in the live smoke.

Test Python and Bash for failure after a print, exit codes 40 and 41, a real
timeout and an output stop. Test a final exception after long warnings,
multibyte text, invalid UTF-8, escaped control characters, the encoded frame
limit and diagnostic separation. Record queue, execution and cleanup timings.

Test FIFO ordering, multiple chats per guest, queue bounds and active
duplicate IDs. Cover equal keys from different clients in a unit test.
Check peer identity, input isolation, disconnect while queued or streaming
input, timeout, cancellation and restart recovery. Verify deadline refusal
at admission and before launch. Test timeout conversion with an injected
monotonic clock.

### 2. Switch OmniChat to the pool

In the same OmniChat change, route all sandbox jobs through the pool client
and remove `runner/`, its service files and runner-only tests that now
live in Sandbox Pool. Remove the old client protocol, client-wide runner
admission locks, separate MP3 connection and Bash's Python wrapper. Keep
the per-reply lock and the tests for OmniChat's tool and upload routes.
Keep transcription local and disabled when the Python pilot is active.
The ASR worker still decodes the original upload outside the sandbox.

Size the OmniChat deadlines for the pool's documented budget. The old
14-second deadlines for CSV and Python leave about two seconds for setup
and execution once the pool reserves cleanup time. Allow 25 seconds at
execution start for the full execution window and add time for queueing
and input transfer to the client deadline.

Prepare both builds before the maintenance window. Stop OmniChat, drain
and stop the old launcher, and confirm its job cgroups are empty. Start
the pool, run the dc2 acceptance checks, then start the updated OmniChat.
A short outage is expected. Disable the old launcher before bringing the
app back. Keep the previous launcher build, config and idle state with the
matching OmniChat revision and config for manual rollback. To roll back,
stop OmniChat and the pool, confirm pool cleanup, then restore and start
the previous pair.

**Acceptance.** Verify CSV upload inspection, Python, Bash, Python with a
selected CSV and `create_csv` in OmniChat. Verify that CSV generation and
inspection share one deadline and that Bash stderr and nonzero exit codes
reach the model. Test MP3 uploads on a local instance with transcription
enabled and check that the Python pilot still disables that route. Check
clear errors for queue overflow and restart. Exercise rollback and send a
tool call and CSV upload through the restored pair. Test an MP3 upload
after rollback where transcription is enabled. The rollback window ends
when the new app and pool pass these checks. Then retire the old launcher
and its sockets on dc2. The rollback build and state can be removed then.

If a second slot is needed, measure two jobs beside the loaded models on
dc2 and verify the aggregate limits and startup checks. Run two Python
jobs concurrently and verify disjoint host UID and GID mappings and input
isolation. Cancel one job and check that the other can finish. Exercise
cleanup failure with a sibling active and restart with jobs waiting before
enabling two slots in normal use.

### 3. Add file output and temporary reads

Let approved tool jobs return files through the pool. Add bounded read-back
of longer output when a task needs it. Keep chat download authorization in
OmniChat.

**Acceptance.** Test file isolation across chats and guests. Verify that
collection waits for workload teardown when a workload process is still
alive. Confirm that workload and collector processes have zero effective
capabilities. Verify the launcher rejects malformed frames, including
invalid names, and test files beyond type, byte or count limits. Check
validation within the original deadline, publication after cleanup and
attachment headers. Exercise expiry, cancellation and restart before
delivery. Verify that output mounts and pending bytes are cleared.

### 4. Prepare public use

Keep execution and uploads local until the public rollout passes its own
security review. For a two-slot pool, allow public jobs to occupy at most
one slot. Keep the public queue cap below the total queue cap. The trusted
client requests the local or public class within its pool-side permissions.
Define how a temporary chat handles uploads, generated files and text
derived from them.

**Acceptance.** Fill the public queue with jobs from new guest IDs. Verify
that local work can still queue and start. Check what survives a closed
tab, an expired session and an interrupted upload.
Verify the entire storage path if the public profile promises that upload
bytes stay off host disks.

Measure first-call overhead and workspace demand before adding warm spares or
leases. Spares count against host capacity. A lease gets a reply deadline and
cleanup on completion, cancellation or expiry. Keep gVisor as the first
backend while measuring the cost of those changes.
