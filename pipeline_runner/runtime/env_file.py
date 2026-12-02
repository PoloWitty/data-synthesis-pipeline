"""Small, dependency-free loader for the project's ``.env`` files.

The runner reads LLM API settings from ``.env`` in the current working
directory. Values are ordinary ``KEY=VALUE`` lines; blank lines and lines
starting with ``#`` are ignored, ``export KEY=VALUE`` is accepted, and a
single pair of matching single or double quotes around a value is removed.
"""

import os
import re
from pathlib import Path

_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def parse_env_text(text):
    """Return the key/value pairs in ``text``; later lines win."""
    values = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        key, separator, value = line.partition("=")
        key = key.strip()
        if not separator or not _KEY.fullmatch(key):
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        values[key] = value
    return values


def load_env_file(path, *, override=True):
    """Load ``path`` into ``os.environ`` and return the parsed values.

    A missing file is not an error. With ``override=False`` an existing
    environment variable keeps its value.
    """
    path = Path(path)
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return {}
    values = parse_env_text(text)
    for key, value in values.items():
        if override or key not in os.environ:
            os.environ[key] = value
    return values
