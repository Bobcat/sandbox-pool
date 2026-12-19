# Sandbox Pool

Sandbox Pool is a planned Linux service for running assistant tools in isolated
sandboxes. It will share a limited number of execution slots fairly among users
and return command output, errors, and exit status to the calling app.

OmniChat is the first planned integration. The
[design proposal](https://github.com/Bobcat/sandbox-pool/pull/1) describes the
service and how the existing runner will move here.
