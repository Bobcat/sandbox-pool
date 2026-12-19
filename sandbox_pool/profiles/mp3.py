"""Fixed guest command and result contract for MP3 inspection."""

import json
from math import isfinite


FFPROBE_SHA256 = "a1ff3a4a91a4eb0080659fbd2ae9b8c3aa9c0d3e0d701f302540d3710d380bc9"
MAX_DURATION_MS = 2 * 60 * 60 * 1000
GUEST = """\
os.execv('/usr/bin/ffprobe', ['/usr/bin/ffprobe', '-v', 'quiet',
         '-protocol_whitelist', 'file', '-f', 'mp3', '-show_entries',
         'format=format_name,duration', '-of', 'json', '/input.mp3'])
"""


def outcome(output: bytes, exit_code: int) -> dict[str, str | int] | None:
    try:
        result = json.loads(output) if output.strip() else {}
    except (ValueError, RecursionError):
        return None
    if exit_code == 1:
        return {"status": "invalid_mp3"} if result == {} else None
    if exit_code != 0:
        return None
    try:
        info = result["format"]
        if info["format_name"] != "mp3":
            return {"status": "invalid_mp3"}
        seconds = float(info["duration"])
    except (ValueError, KeyError, TypeError, OverflowError):
        return {"status": "invalid_mp3"}
    if not isfinite(seconds) or seconds <= 0:
        return {"status": "invalid_mp3"}
    if seconds > 7201 or not 0 < (duration := round(seconds * 1000)) <= MAX_DURATION_MS:
        return {"status": "too_long"}
    return {"status": "ok", "duration_ms": duration}
