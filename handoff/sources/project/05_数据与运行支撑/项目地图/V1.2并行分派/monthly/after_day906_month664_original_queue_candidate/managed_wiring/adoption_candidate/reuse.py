"""Load the accepted earlier adoption source with explicit, checked binding points."""
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[2] / "daily_month_next_after_cross032_040_candidate/adoption_candidate"
PINS = {
    "transaction.py": "cf7ff2765bd1c27fe3bbbc4c144e89289babc541d4a3a3a895d418a419daccb6",
    "proof.py": "9cc80a5ae04239f53021ca09553f92c202d66d7032c4d4d0c53b3b0bcdfef62a",
    "adopt.py": "56001656d6c37a239ed4429090b792669b645b75e73256d36108c041551aebce",
    "native_identity_readonly.py": "9f415261d2f5625e452145e0fad9abe36ed29cf7084b4906f8582314840f59a2",
}


def pinned(path, digest):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("ACCEPTED_SOURCE_DRIFT:" + str(path))
    return raw.decode()


def bind(namespace, name, edits=()):
    path = DONOR / name
    raw = pinned(path, PINS[name])
    for before, after, expected in edits:
        if raw.count(before) != expected:
            raise ValueError("ACCEPTED_ADOPTION_BINDING_SITE_CHANGED:" + name + ":" + before)
        raw = raw.replace(before, after)
    exec(compile(raw, str(path), "exec"), namespace)
