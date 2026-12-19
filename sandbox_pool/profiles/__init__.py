"""Fixed job profiles and the identity checks shared by their guest entry points."""

from dataclasses import dataclass

from . import csv, mp3, python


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

INSPECTION_LIMITS = {
    "memory.max": "167772160", "memory.swap.max": "0", "pids.max": "56",
    "cpu.max": "25000 100000",
}
CODE_LIMITS = {**INSPECTION_LIMITS, "memory.max": "2147483648", "cpu.max": "200000 100000"}


@dataclass(frozen=True)
class Profile:
    guest: str
    limits: dict[str, str]
    image_mib: int
    input_name: str
    input_limit: int
    program_name: str = ""

    @property
    def has_program(self) -> bool:
        return bool(self.program_name)


PROFILES = {
    "python": Profile(python.GUEST, CODE_LIMITS, 256, "input.csv", csv.MAX_BYTES, "code.py"),
    "bash": Profile(BASH_GUEST, CODE_LIMITS, 32, "input.csv", csv.MAX_BYTES, "command.sh"),
    "csv": Profile(csv.GUEST, INSPECTION_LIMITS, 32, "input.csv", csv.MAX_BYTES),
    "mp3": Profile(mp3.GUEST, INSPECTION_LIMITS, 32, "input.mp3", 128 * 1024 * 1024),
}
