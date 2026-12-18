# Sandbox Pool design

Status: proposed, 18 December 2026

Sandbox Pool runs tools for several chats at once. It owns admission,
execution and cleanup. OmniChat owns the conversation, file access and
which tools a chat can use. The first client runs beside the pool on dc2.

## Current runner

OmniChat already waits for the runner until the tool deadline. A lock in the
client and a serial listener in the launcher limit Python, Bash and CSV
inspection to one shared slot. Each call runs in a fresh gVisor sandbox.
MP3 inspection has its own listener in the launcher.

The source for the move is [OmniChat main at `5d825cd`](https://github.com/Bobcat/omni-chat/tree/5d825cd4ff5855439d2fa588094ff75228178d7b).
See the [client](https://github.com/Bobcat/omni-chat/blob/5d825cd4ff5855439d2fa588094ff75228178d7b/app/upstreams/runner/client.py#L91)
and the [launcher](https://github.com/Bobcat/omni-chat/blob/5d825cd4ff5855439d2fa588094ff75228178d7b/runner/launcher.py#L304).

## Connection and ownership

```mermaid
flowchart LR
    Browser --> App[OmniChat]
    App -->|Authenticated Unix socket| Queue[Sandbox Pool admission]
    Queue --> Launcher[Launcher]
    Launcher --> Guest[Fresh gVisor sandbox]
    Guest -->|Output and status| Launcher
    Launcher -->|Result after cleanup| App
```

The pool listens on a Unix socket. It grants the app account access to the
socket path. Both processes verify peer credentials supplied by Linux.
One connection carries one job. The app sends its run ID, profile, deadline,
scheduling key and any approved input bytes. The pool returns the matching
result. The launcher owns the runtime, executable arguments and mounts.
A separate host would use authenticated transport with the same job contract.

OmniChat checks that each input belongs to the requesting chat. The pool
receives bytes, and chooses the sandbox paths. OmniChat owns chat history and
publishes any downloads after checking ownership again.

A job carries an absolute UTC deadline in Unix milliseconds. At receipt,
the pool converts the remaining time to a monotonic deadline. The deadline
covers queueing and execution. Each also has a pool-side cap. An expired
request cannot start. Across two hosts, synchronize the clocks using NTP.

## Scheduling and isolation

OmniChat derives an opaque `fairness_key` from the server-side guest ID.
All chats in one browser profile count as one guest. The caller's identity
comes from the socket. The scheduling key is scoped to the authenticated
client. The browser and the model have no way to supply that key directly.

The pool keeps one bounded queue with FIFO order within each key. It rotates
between eligible keys. When a guest has a job running and another guest is
waiting for their first slot, the waiting guest gets the next free slot.
A guest can use the second slot while nobody else is waiting. Running jobs
finish or reach their limit before another job takes the slot. For example,
if A has both slots and B arrives, B gets the first freed slot ahead of A's
next job.

The pool caps both pending jobs and queued input bytes. It applies a per-key
queue cap and a total cap. Inspecting an upload counts as work. Profiles that
share a host count against its aggregate resource budget. Before public
access, set a joint limit for public work. A new guest cookie can give a
visitor a new scheduling key.

OmniChat keeps its per-reply attempt budget. The pool enforces queue limits,
execution limits and full cleanup. Start with one sandbox per call. The
first concurrency target is two simultaneous sandboxes, subject to measured
host headroom and aggregate limits. Keep the existing gVisor checks and
resource limits for each workload. The pool starts with fresh sandboxes on
demand.

Disconnect removes a pending job or cancels that job's running sandbox. A
slot becomes free after the launcher has reaped the process and emptied its
cgroup. If cleanup cannot be confirmed, fail closed and reconcile the state
before admitting work again. Keep input and output limits during teardown.

## Output

The pool returns the execution status, the guest exit code when available,
bounded stdout and stderr, and any truncation or stop markers as fields.
The launcher determines status independently of guest text. Capture both
streams under byte limits while the job runs. Keep a bounded stdout preview
when a program fails so the model can use the partial result alongside the
error. Keep runtime setup diagnostics separate from the guest streams. Log
run IDs, statuses and timings without writing guest output to the journal.

Keep the current starting bounds of a 16 KiB stdout preview and a 64 KiB
hard stop. Report when the program finished and when the cap stopped it.
Record queue wait, execution and cleanup time independently.

For files, use a dedicated output directory and transfer approved files to
OmniChat with bounded sizes and safe display names. Publish only validated
outputs after cleanup. OmniChat owns download access and retention. Raw
output remains untrusted, including text that looks like an instruction.

If longer output needs to be read again within the reply, keep a bounded
copy with a reference that expires at reply end. A preview can show the
first and last lines and mark the gap. A shared workspace across Bash and
Python calls is a later option. It would lease a sandbox to one reply and
charge the slot for the full lease, including time between calls.

## Implementation phases

### 1. Move the runner

Import `runner/`, its systemd unit, pinned assets and relevant runner tests
from the recorded OmniChat revision. Keep the current socket contract and
profiles during the move.

**Acceptance.** Build and run from the new checkout on dc2. Verify Python,
Bash, CSV and the MP3 inspection fixture. Check peer identity, input isolation,
timeout, cancellation and restart recovery. Switch the app only after the
standalone runner passes and check one toolcall through OmniChat.

### 2. Add the queue

Add the per-guest scheduling key, the UTC deadline and the bounded queue.
Once the pool owns admission, remove the app's global runner lock. Exercise
the queue with one slot before enabling two.

**Acceptance.** Use deterministic A/B tests for order, separate guests and
multiple chats from one guest. Verify expiry while waiting, queue bounds and
cancellation while queued or running. Measure dc2 resource use beside the
loaded models before raising aggregate caps. Check that cancelling one job
leaves the other running and that both slots return after cleanup.

### 3. Return structured output

Report exit code, bounded stdout and stderr, partial output on failure and
truncation status. Record queue, execution and cleanup timings.

**Acceptance.** Test normal output, failure after a print, a nonzero exit
code, multibyte text at a cap and stopped execution. Check the actual tool
result sent to the model and verify that logs contain no guest output.

### 4. Add file output and temporary reads

Let approved tool jobs return files through the pool. Add bounded read-back
of longer output when a task needs it. Keep chat download authorization in
OmniChat.

**Acceptance.** Test file isolation across chats and guests, validation and
publication after cleanup, and expiry of temporary output references at reply
end. Exercise stop, timeout and restart during publication.

### 5. Prepare public use

Set capacity and retention rules for public execution and uploads. Define how
a temporary chat handles uploads, generated files and text derived from them.

**Acceptance.** Test many new guest IDs against the shared public cap and
verify local access under public load. Check what survives a closed tab, an
expired session and an interrupted upload. Verify the entire storage path if
the public profile promises that upload bytes stay off host disks.

Measure first-call overhead and workspace demand before adding warm spares or
leases. Spares count against host capacity. A lease gets a reply deadline and
cleanup on completion, cancellation or expiry. Keep gVisor as the first
backend while measuring the cost of those changes.
