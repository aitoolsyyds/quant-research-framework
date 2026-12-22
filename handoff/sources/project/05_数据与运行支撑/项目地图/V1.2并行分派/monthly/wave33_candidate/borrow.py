"""Use the exact Wave32 branch and transaction implementations for the new scopes."""

from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path


HERE = Path(__file__).resolve().parent
WAVE32 = HERE.with_name("wave32_candidate")
PINS = {
    "borrow.py": "4ae1d501cb1c89b7d6fa06f1055de5c8ee6740bbc7c95c1e00d103344559b3c0",
    "contract.py": "2b64973efb5842e65ea7cbd5732cfed28f45792b0233dcec2771d2bbb02f5b55",
    "controller.py": "cbb20bc6e581033057d70f84561d56d797fa0f284c72ff1d2985e9148c653d19",
    "native.py": "144949bc2b4eadaf7080e3931233960c26ae90e53467a5ddcabd21b8c2990a39",
    "month_adapter.py": "60a84dcf71c51903f32b647ddf826347e05a4a1744147d9f8bb4f0c8ddc30970",
    "review.py": "910c24fd25f3e0dd21da516542bf2147436969878c7558c50cdb069e2c1e3533",
    "admission/adopt.py": "3b92d39520125e03722b8c9754a419a3a717d25fd83a7d784431b15e819782ff",
    "preflight_candidate.py": "0ccfa24a123a2dcabea8ca2038544bd1a65deb7a67c450461138b7341345f870",
    "moderator_follow_candidate/follow.py": "680e9a670bf21a020e7f440f92e0c3c973f523db3bd7db4d0a398475aee78dae",
}


def checked(name):
    path = WAVE32 / name
    body = path.read_bytes()
    if sha256(body).hexdigest() != PINS[name]:
        raise ValueError("PINNED_WAVE32_SOURCE_CHANGED:" + name)
    return body.decode()


def original_runner():
    checked("borrow.py")
    spec = spec_from_file_location("_reserved_wave32_source_rebinding", WAVE32 / "borrow.py")
    source = module_from_spec(spec)
    spec.loader.exec_module(source)
    return source


def inherited(name):
    source = original_runner()
    return source.unwrap(source.original(name), checked(name))


def execute(namespace, name, edits=(), *, expanded=True, suppress_main=False):
    path = Path(namespace["__file__"]).resolve()
    text = inherited(name) if expanded else checked(name)
    for old, new in edits:
        if old not in text:
            raise ValueError(f"WAVE32_SCOPE_ADAPTATION_POINT_MISSING: {old}")
        text = text.replace(old, new)
    if suppress_main:
        text = text.replace('if __name__ == "__main__":', 'if False:')
    exec(compile(text, str(path), "exec"), namespace)


def original(name):
    return original_runner().original(name)


def replace(text, edits):
    return original_runner().replace(text, edits)
