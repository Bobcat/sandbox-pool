# Sandbox Pool

Sandbox Pool is a Linux service for running assistant tools in isolated gVisor
sandboxes. It queues jobs from local clients over a Unix socket. It supports
Python, Bash, CSV inspection, and MP3 inspection. For Python and Bash, it
returns bounded output, errors, and the exit code when available.

OmniChat will be the first client.

- [Local setup, tests, and socket protocol](docs/local-pool.md)
- [Service design](docs/design.md)
