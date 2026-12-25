# Sandbox Pool design

Status: proposed, 18 December 2026

Sandbox Pool handles admission, execution and cleanup for gVisor jobs.
OmniChat connects over a local Unix socket and owns conversations, file
access and tool selection.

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
header with its run ID, profile, deadline, scheduling key, access class,
required storage and the byte lengths of the program, file records and
chat. The pool checks the account's access to the class and profile before queueing. The client
sends code and files once the pool confirms volatile staging on that socket.
Each client generates a fresh random run ID per job. The pool scopes IDs
to the client account and refuses duplicate IDs among queued or active
jobs. Each job returns its result over its own connection. If the socket
closes during or after admission, the client reports the error and does
not retry automatically.

Python and Bash use the same socket. A remote pool could use an
authenticated network transport for the same jobs and results.

Define each profile's guest entry point, pinned image, program path and
resource limits together. Mount the program read-only in the guest.

Apply the same checks to every profile. The launcher verifies the pinned
Sentry executable, subordinate UID and GID mappings, job cgroup membership
and limits, network isolation and the read-only root. Before the workload
starts, a fixed probe inside gVisor checks for the gVisor marker, the
expected unprivileged UID and GID, zero effective capabilities and the
absence of home and GPU device mounts. The probe and the workload run
under the same sandbox restrictions. If any check fails, stop the job.

### Deadlines

OmniChat sends the time left in the tool budget as integer
milliseconds in `timeout_ms` just before writing the header. It keeps its
original monotonic deadline and closes the socket when that deadline
passes. Sandbox Pool owns queue admission.

The pool adds the received duration to its own monotonic clock once.
The budget covers queueing, code and file transfer, execution, file
collection, cleanup and reply delivery.
The first local implementation accepts at most 300 seconds in the
header and caps queue wait and execution separately. The client deadline
also covers the time spent sending the header.

Before admitting a job, check that enough time remains for transfer,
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
Waiting jobs hold bounded headers in memory. Write an empty durable
pending marker before creating the job directory. Verify the private
tmpfs mounts and space for the program, both file transfers, the optional
chat and control files before confirming [admission](local-pool.md#local-socket-contract).
Discard incomplete transfers on expiry or disconnect.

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
of the exit code. Keep launcher and runtime diagnostics on their own
channel. Log run IDs, statuses and timings. Keep raw guest output out of
operational logs.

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

Bash and Python receive the same [file records](local-pool.md#file-records).
The supervisor populates fresh, bounded mounts before starting gVisor.
It seals `/input/` read-only and leaves `/output/` writable. Each mount
allows 64 MiB plus one page per permitted entry for partial pages.
Guest `/tmp/` holds 256 KiB and disappears after the call.

An optional `/chat.json` uses the same sealed file mount as the program.
The pool treats its contents as opaque bytes. The nested worker checks
the declared size and read-only, noexec, nodev and nosuid flags before
starting gVisor. A job that declares zero bytes must have no such mount.
The separate 8 MiB allowance leaves the file trees and their quotas intact.
An upload named `chat.json` remains at `/input/chat.json`.

After a normal exit, including a nonzero exit, the supervisor waits for
all workload processes to leave the job cgroup and seals `/output/`
read-only. A child process collects the tree in private mount, IPC and
network namespaces. Its root is the sealed output mount. It retains only
a private result descriptor and runs with the file owner's subordinate
UID and GID, no supplementary groups, no capabilities and no new privileges.

Only the collector walks guest-created paths. It opens entries relative
to directory descriptors with `openat2`, rejects links and special files,
and copies bytes without parsing file contents. The pool rechecks record
names, lengths and totals against the unchanged inputs. A failed check
discards the whole replacement. Collection uses the job's existing slot
and deadline. The pool holds the bounded reply in memory across cleanup,
then sends it to the client. OmniChat owns persistence and download access.

For longer text, return a bounded copy to the client for read-back using
the same decoding and escaping as the preview. OmniChat keeps the copy in
memory for the reply, with a fallback expiry if the reply is abandoned.
The preview can mark a gap between the first and last lines. Output remains
untrusted data. A shared Bash and Python workspace is a later option. It
would reserve a slot for the whole reply, including the time between calls.

## Service verification

**Acceptance.** Run Python and Bash through the same socket. Verify both
pass the common isolation checks and see fresh scratch directories. Check
that the fixed calculation returns `385`. Queue Python behind Bash and
run Bash after cancelling Python.

Test Python and Bash for failure after a print, exit codes 40 and 41, a real
timeout and an output stop. Test a final exception after long warnings,
multibyte text, invalid UTF-8, escaped control characters, the encoded frame
limit and diagnostic separation. Record queue, execution and cleanup timings.

Test FIFO ordering, multiple chats per guest, queue bounds and active
duplicate IDs. Cover equal keys from different clients in a unit test.
Check peer identity, program isolation, disconnect while queued or sending
code, timeout, cancellation and restart recovery. Verify deadline refusal
at admission and before launch. Test timeout conversion with an injected
monotonic clock.

## OmniChat verification

Follow the [local service guide](local-pool.md). Run both tools through
the OmniChat client. Check stdout, stderr, exit codes, cancellation and
queue errors.

## Additional execution slots

If a second slot is needed, measure two jobs beside the loaded models on
dc2 and verify the aggregate limits and startup checks. Run two Python
jobs concurrently and verify disjoint host UID and GID mappings and input
isolation. Cancel one job and check that the other can finish. Exercise
cleanup failure with a sibling active and restart with jobs waiting before
enabling two slots in normal use.

## File output and temporary reads

Let approved tool jobs return files through the pool. Add bounded read-back
of longer output when a task needs it. Keep chat download authorization in
OmniChat.

**Acceptance.** Test file isolation across chats and guests. Verify that
collection waits for workload teardown when a workload process is still
alive. Confirm that workload and collector processes have zero effective
capabilities. Verify the launcher rejects malformed frames, including
invalid names, and test files beyond type, byte or count limits. Check
collection within the original deadline and delivery after cleanup. Exercise expiry, cancellation and restart before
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
