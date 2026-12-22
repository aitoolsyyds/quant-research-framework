"""Load the reviewed paired-production code with exact scope substitutions."""
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parents[1] / "wave29/pair_controller_candidate_v2"
PINS = {
    "contract.py": "523d755b570464ef96380982a4e961b82a66272ab22bcdba8f51dd181d78d093",
    "controller.py": "caa1d9d29f1f93ae8a6f22ef7f652e6bc9d983d467e99f0cfaaee2be5c00b7c7",
    "native.py": "f70989b9ee55be22b58d994e114a2eecb85f100079041a14bb1aac8e8f24402a",
    "fiscal_gate.py": "b1d449b88f73fd63ae04118d3e5d0ae6b25e233881e13fc6a04d14bef9c17eac",
    "month_adapter.py": "e575396f875515f56c61024ffd925401d3ace7a087d17d013aa4be5479d236f2",
}


def execute(namespace, changes=(), *, delete=None):
    path = Path(namespace["__file__"]).resolve()
    raw = (PREVIOUS / path.name).read_bytes()
    if sha256(raw).hexdigest() != PINS[path.name]:
        raise ValueError(f"Previous controller source changed: {path.name}")
    source = raw.decode()
    for old, new in changes:
        if source.count(old) != 1:
            raise ValueError(f"Unexpected number of bindings in {path.name}: {old}")
        source = source.replace(old, new)
    if delete:
        first, last = delete
        start = source.index(first)
        end = source.index(last, start)
        source = source[:start] + source[end:]
    exec(compile(source, str(path), "exec"), namespace)
