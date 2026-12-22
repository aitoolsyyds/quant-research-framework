"""Run frozen B101 phases for the exact owned remaining bucket-14 scope."""
import argparse
import ast
from pathlib import Path
import sys

HOME = Path(__file__).resolve().parent
sys.path.insert(0, str(HOME.parent / "month61_autonomous_v1"))
from controls import B101, MIB, bound, doc, module, need, publish, read

BUCKET = 14
OWN = HOME / "bucket_14"
PLAN = HOME / "execution_scope.json"
CODE_SHA = "63188cd863b30aab37207bfbee5995060fc936169a0eacbac9f8b05572a84a3b"
STATUS = "OWNED_EXACT_B101_BUCKET14_2011_2025_CALCULATION_CHECK_ONLY"


def prepare():
    scope, scope_pin = doc(OWN / "prespecified_scope.json")
    need(scope["bucket"] == BUCKET and set(scope["years"]) == set(map(str, range(2011, 2026)))
         and scope["full_structure_keys"] == 429074 and scope["independent_samples"] == 21960,
         "EXACT_REMAINING_BUCKET14_SCOPE")
    adapter, _ = read(B101 / "adapter.py")
    need(adapter["sha256"] == CODE_SHA, "FROZEN_B101")
    print(publish(PLAN, dict(status=STATUS, bucket=BUCKET, scope=scope_pin,
        phases=["input", "expected", "readback"], adapter=adapter,
        prepared_parts=scope["exact_prepared_parts"], public_reference_pins=scope["public_reference_pins"],
        threads=2, budgets=dict(encoded_prepared=scope["expected_read_bytes"], decoded_arrow=256*MIB,
                               output=64*MIB, reserve=8*2**30, rss=1024*MIB),
        original_source_opens=False, production_result_opens=False, effects=False)))


def phase(mode):
    release, pin = doc(PLAN)
    need(release["status"] == STATUS and release["bucket"] == BUCKET and
         release["budgets"]["rss"] == 1024*MIB and release["budgets"]["output"] == 64*MIB,
         "EXACT_OWNED_SCOPE_AND_RESOURCES")
    program = module("_month61_E_b101", B101 / "adapter.py", CODE_SHA)
    _, raw = read(B101 / "adapter.py")
    node, = (n for n in ast.parse(raw).body if isinstance(n, ast.FunctionDef) and n.name == "phase_run")
    source = ast.get_source_segment(raw.decode(), node)
    for old, new in {
        "release_path.parent==CTL": "release_path==OWNED_PLAN",
        "'RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE'": "OWNED_STATUS",
        "own.parent.is_relative_to(HERE) and own.parent.parent==HERE": "own==OWNED_OUTPUT",
    }.items():
        need(source.count(old) == 1, "EXACT_PATH_ADAPTATION")
        source = source.replace(old, new)
    vars(program).update(OWNED_PLAN=PLAN, OWNED_STATUS=STATUS, OWNED_OUTPUT=OWN)
    exec(compile(source, str(B101 / "adapter.py") + ":owned_scope_binding", "exec"), vars(program))
    program.phase_run(mode, BUCKET, PLAN, pin["sha256"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("prepare", "input", "expected", "readback"))
    args = parser.parse_args()
    prepare() if args.phase == "prepare" else phase(args.phase)
