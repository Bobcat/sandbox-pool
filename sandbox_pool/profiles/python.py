"""Python entry script with a bounded exception diagnosis."""

MAX_PYTHON_DIAGNOSTIC_BYTES = 512
DIAGNOSTIC_PREFIX = b"SANDBOX_PYTHON_ERROR "

GUEST = f"""\
import sys

sys.path.append('/usr/lib/python3.12/site-packages')
program = 'run_python'
try:
    with open('/code.py', encoding='utf-8') as script:
        exec(compile(script.read(), program, 'exec'), {{'__name__': '__main__'}})
except Exception as error:
    line = None
    trace = error.__traceback__
    while trace is not None:
        if trace.tb_frame.f_code.co_filename == program:
            line = trace.tb_lineno
        trace = trace.tb_next
    if isinstance(error, SyntaxError) and error.filename == program:
        line = error.lineno
    location = f' on line {{line}}' if line is not None else ''
    message = str(error.msg) if isinstance(error, SyntaxError) else str(error)
    detail = f'{{type(error).__name__}}{{location}}: {{message[:{MAX_PYTHON_DIAGNOSTIC_BYTES}]}}'
    detail = ''.join(char if char.isprintable() else ' ' for char in detail)
    detail = detail.encode('utf-8', errors='replace')[:{MAX_PYTHON_DIAGNOSTIC_BYTES}]
    detail = detail.decode('utf-8', errors='ignore').encode('utf-8')
    os.write(2, b'\\n' + {DIAGNOSTIC_PREFIX!r} + detail + b'\\n')
    raise SystemExit(1) from None
"""
