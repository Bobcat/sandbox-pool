# Sandbox Pool

Sandbox Pool runs Python and Bash in isolated gVisor sandboxes on Linux.
OmniChat submits programs over a local Unix socket. The pool queues each
job and returns bounded stdout and stderr, the execution status and the
exit code when available.

- [Local setup, tests, and socket protocol](docs/local-pool.md)
- [Service design](docs/design.md)
