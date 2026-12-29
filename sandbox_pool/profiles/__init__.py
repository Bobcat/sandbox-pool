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


def _bash_guest(**extra: str) -> str:
    env = {"PATH": "/usr/bin", "LC_ALL": "C", **extra}
    return f"""\
with open('/command.sh', encoding='utf-8') as source:
    command = source.read()
os.execve('/usr/bin/bash', ['/usr/bin/bash', '--noprofile', '--norc', '-c', command], {env!r})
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
    "bash": Profile(_bash_guest(), CODE_LIMITS, 32, "command.sh"),
    "bash_python": Profile(_bash_guest(PYTHONPATH="/usr/lib/python3.12/site-packages", PYTHONDONTWRITEBYTECODE="1",
                                       OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1"),
                           CODE_LIMITS, 256, "command.sh"),
}
