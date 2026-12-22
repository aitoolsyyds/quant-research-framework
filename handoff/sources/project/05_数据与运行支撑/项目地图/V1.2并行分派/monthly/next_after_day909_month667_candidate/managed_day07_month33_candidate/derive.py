"""Retarget the successful Day06/Month31 controller with counted source edits."""
import ast
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "next_after_day908_month666_candidate/managed_day06_month31_candidate"
PINS = {
    "controller.py": "e32e65329a80bc7811e3790ebb81157fd12046902cba729ab3bb071c1bbf14ad",
    "native.py": "965c4af1650613cbbb788c2574ea00b4fd525926acaee8de356e0ed09e77e6cb",
    "release.py": "97a463688f4c005e42550f28d10f6d76630c2c17d53f4f1c885c84a6e30aafc3",
    "month_adapter.py": "e575396f875515f56c61024ffd925401d3ace7a087d17d013aa4be5479d236f2",
    "prepare_pair.py": "6e04dc13af51596f07f8415fba5c0358442d994229143cb3bf5ecd66abbfcd6d",
    "contract.py": "0783d6bf8bae032080ee9b4b66632c4ca08a14fb8bfa2911cc43516dcf0148f9",
}
JOB = ("day06-month31-after-cross080-088", "day07-month33-after-cross096-104", 1)
EDITS = {
    "controller.py": (JOB,
        ("RUN_DAILY06_2024_AND_MONTH31_2019_AFTER_FISCAL138_AND_CROSS080_088",
         "RUN_DAILY07_2024_AND_MONTH33_2019_AFTER_FISCAL140_AND_CROSS096_104", 1),
        ("wave31_handoff", "wave32_handoff", 1),
        ('queue["fiscal138"]', 'queue["fiscal140"]', 1),
        ('if sys.argv[1:] in (["preflight"], ["stage"]):', 'if sys.argv[1] in ("preflight", "stage"):' , 1),
        ('if sys.argv[1] in', 'if len(sys.argv) > 1 and sys.argv[1] in', 1),
        ('return preflight_main(stage=sys.argv[1] == "stage")',
         'return preflight_main(stage=sys.argv[1] == "stage", argv=sys.argv[2:])', 1)),
    "native.py": (("FROZEN, DAY, 57936, 72", "FROZEN, DAY, 61110, 72", 1),
                  ("YEAR=2019, BUCKET=31", "YEAR=2019, BUCKET=33", 1)),
    "release.py": (JOB, ("57936, 72", "61110, 72", 1), ("27206, 1464", "24034, 1464", 1),
        ("ACTUAL_PAIR_DAY06_MONTH31_RELEASED", "ACTUAL_PAIR_DAY07_MONTH33_RELEASED", 1),
        ("wave31_handoff", "wave32_handoff", 2)),
    "month_adapter.py": (),
    "prepare_pair.py": (),
}


def original(name):
    source = DONOR / name
    raw = source.read_bytes()
    if source.resolve() != source or sha256(raw).hexdigest() != PINS[name]:
        raise ValueError("EXACT_SUCCESSFUL_DAY06_MONTH31_SOURCE_REQUIRED:" + name)
    return raw.decode()


def bind(source, edits):
    for before, after, count in edits:
        if source.count(before) != count:
            raise ValueError("ORIGINAL_CHANGE_SITE_COUNT:" + before)
        source = source.replace(before, after)
    return source


if __name__ == "__main__":
    for name, edits in EDITS.items():
        result = bind(original(name), edits)
        ast.parse(result, filename=name)
        path = HERE / name
        if path.is_file():
            if path.read_text() != result:
                raise ValueError("PRESERVE_EXISTING_CANDIDATE:" + name)
        else:
            with path.open("x") as stream:
                stream.write(result)
