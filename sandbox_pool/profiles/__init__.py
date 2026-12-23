"""Fixed job profiles and the identity checks shared by their guest entry points."""

from dataclasses import dataclass

from . import python


CHECK_GUEST = """\
import os

with open('/proc/gvisor/kernel_is_gvisor', 'rb'):
    pass
if os.geteuid() != 65534 or os.getegid() != 65534:
    raise RuntimeError('Unexpected guest identity')
if os.path.exists('/home') or os.path.exists('/dev/nvidiactl'):
    raise RuntimeError('Unexpected guest mount')
with open('/proc/self/status') as status:
    capabilities = next(line for line in status if line.startswith('CapEff:'))
    if int(capabilities.split()[1], 16):
        raise RuntimeError('Unexpected guest capabilities')
print('ready', flush=True)
"""

BASH_GUEST = """\
with open('/command.sh', encoding='utf-8') as source:
    command = source.read()
os.execve('/usr/bin/bash', ['/usr/bin/bash', '--noprofile', '--norc', '-c', command],
          {'PATH': '/usr/bin', 'LC_ALL': 'C'})
"""

CODE_LIMITS = {
    "memory.max": "2147483648", "memory.swap.max": "0", "pids.max": "56",
    "cpu.max": "200000 100000",
}


@dataclass(frozen=True)
class Profile:
    guest: str
    limits: dict[str, str]
    image_mib: int
    program_name: str


PROFILES = {
    "python": Profile(python.GUEST, CODE_LIMITS, 256, "code.py"),
    "bash": Profile(BASH_GUEST, CODE_LIMITS, 32, "command.sh"),
}
