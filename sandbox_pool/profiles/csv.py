"""Fixed inspection program for the offline Python guest."""

MAX_BYTES = 1024 * 1024
GUEST = """\
import _csv

_csv.field_size_limit(16384)
try:
    with open('/input.csv', encoding='utf-8', newline='') as source:
        reader = _csv.reader(source, strict=True)
        columns = 0
        rows = 0
        for row in reader:
            if not rows:
                columns = len(row)
            rows += 1
            if not 0 < columns <= 128 or len(row) != columns or rows > 10000:
                raise ValueError
        if not rows:
            raise ValueError
    print(rows, columns)
except (UnicodeError, ValueError, _csv.Error):
    print('invalid')
"""


def outcome(output: bytes, exit_code: int) -> dict[str, str | int] | None:
    if exit_code != 0:
        return None
    if output == b"invalid\n":
        return {"status": "invalid_csv"}
    fields = output.strip().split()
    if len(fields) == 2 and all(value.isdigit() and len(value) <= 5 for value in fields):
        rows, columns = map(int, fields)
        if 1 <= rows <= 10000 and 1 <= columns <= 128:
            return {"status": "ok", "rows": rows, "columns": columns}
    return None
