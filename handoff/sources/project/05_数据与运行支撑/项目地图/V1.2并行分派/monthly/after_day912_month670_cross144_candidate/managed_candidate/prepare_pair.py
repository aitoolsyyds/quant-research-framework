"""No-replacement stage publication and exact empty owner checks."""
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from contract import BRANCHES, CLAIM, DAY_OWNER, DAY_RESULT, HERE, MONTH_OWNER, need, pin


def publish(path, value):
    raw = (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode()
    if not path.is_file():
        with NamedTemporaryFile("wb", dir=path.parent) as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
            try:
                os.link(stream.name, path)
            except FileExistsError:
                pass
    need(path.resolve() == path and path.read_bytes() == raw, "PRESERVE_EXISTING_DIFFERENT_STAGE:" + path.name)
    return pin(path)


def fresh_owners():
    need(not any(os.path.lexists(p) for p in (CLAIM, DAY_OWNER, MONTH_OWNER, BRANCHES, DAY_RESULT)),
         "PRESERVE_EXISTING_SIGNED_OR_NATIVE_OWNER")
