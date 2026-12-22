"""Rebind the original Wave30 supervisor to the exact task 52 and retry002 close."""

from datetime import datetime, timezone
from functools import cache
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import inspect
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import CodeType, FunctionType, SimpleNamespace


CODE = Path(__file__).resolve()
HERE = CODE.parent
FAMILY = HERE.parent
FISCAL = FAMILY.parent
W30 = FISCAL / "wave30_202103_202104_readonly_candidate/managed_candidate"
W30_CODE = W30 / "managed.py"
W30_SHA = "f98178869a2bb4e684d3877bb9f1cde522fd736a7abd4ef3a4f585cf6363b3df"
W30_RELEASE_SHA = "8641dc74e3a701b1b2e758f7c72e1110f05d4156add85ee2c98df8826959faad"
W30_STAGE_SHA = "ce10c94f192a74ebb2853c85591685ab5ad6ad0bbf3f7a2cc3ba02a4194498b3"
FROZEN_SHA = "bb1a6690d1511df34be8e894aad87655f25c4914cd0938bab633aaf222a63a45"
PIN = FAMILY / "ACTUAL_PREFLIGHT_V2.json"
HOME = HERE / "attempt-001"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT, STAGING, ORDER = RUN / "output", HOME / "STAGING.json", HOME / "CONTROLLER_ORDER.json"
SCOPE, BEFORE, KEYS, SAMPLES = "fiscal162.202105.202106", (136, 52692606), 951264, 5832
PERIODS, EXPECTED = ["202105", "202106"], {"202105": 471582, "202106": 479682}
PREVIOUS, BASELINE = "fiscal162.202103.202104", BEFORE
DAY, MONTH = "other39-daily6.05.2024", "month61.29.2019"
CHAIN = [PREVIOUS, "cross26.00.2017.segment.064_072", "day05-month29-after-cross064-072-retry002", SCOPE]
ORDER_SCHEMA = "WAVE31_FISCAL_CONTROLLER_ORDER_V1"
FISCAL_EVENT = "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"


def load_source(name, path, digest):
    if path.resolve() != path or sha256(path.read_bytes()).hexdigest() != digest:
        raise ValueError("WAVE31_PINNED_SOURCE_DRIFT:" + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


W = load_source("_wave31_exact_wave30_managed_runtime", W30_CODE, W30_SHA)
P = W.P
for name in ("INHERITED", "readiness", "WINDOW", "staged_source", "OLD_CODE", "OLD_SHA", "BORROW", "BORROW_SHA"):
    globals()[name] = getattr(W, name)

# Use the original supervisor methods with exactly the new owner and scope globals.
def reuse(fn):
    def relabel(value):
        if isinstance(value, CodeType):
            return value.replace(co_consts=relabel(value.co_consts))
        if isinstance(value, tuple):
            return tuple(relabel(item) for item in value)
        if isinstance(value, str):
            return value.replace("WAVE30_", "WAVE31_").replace("wave30_scope", "wave31_scope")
        return value

    result = FunctionType(relabel(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    result.__kwdefaults__ = fn.__kwdefaults__
    return result


for name in W.donor.prior_runtime.W27.W26.W25.W24.BORROWED:
    if name not in {"runtime", "pinned_module"}:
        globals()[name] = reuse(getattr(W, name))
verify_month_buckets = reuse(W.verify_month_buckets)
original_runtime = reuse(W.original_runtime)
runtime = cache(reuse(W.runtime.__wrapped__))
pinned_module = load_source
original_owner = W.original_owner


def sealed(path, digest):
    ref = P.pin(path)
    need(path.resolve() == path and ref["sha256"] == digest, "WAVE31_SEALED_SOURCE_DRIFT:" + path.name)
    return ref


def source_contract():
    ref = sealed(PIN, FROZEN_SHA)
    frozen = bound(ref)
    native = frozen["native"] | {"scheduler_row": frozen["scheduler"], "original_output_absent": frozen["existing_output_absent"],
                                "original_attempt_absent": frozen["existing_attempt_absent"]}
    changed = frozen["queue"]
    need(frozen["scope"] == SCOPE and changed["ordinal"] == 52 and frozen["expected_total_keys"] == KEYS
         and frozen["original_plan_preflight_exit"] == frozen["numeric_body_opens"] == 0
         and all(frozen[key] is False for key in ("issued", "formal_written", "production_started", "production_lock_opened")),
         "WAVE31_FROZEN_TASK52_REQUIRED")
    return frozen | {"native_metadata": native}, ref


OWNER = source_contract()[0]["queue"]["identity"]["new"]


def code_pins(previous):
    release = sealed(W30 / "RELEASE.json", W30_RELEASE_SHA)
    phase = sealed(W30 / "attempt-001/STAGING.json", W30_STAGE_SHA)
    need(bound(release)["files"]["managed.py"] == sealed(W30_CODE, W30_SHA), "ORIGINAL_WAVE30_MANAGED_RELEASE_DRIFT")
    refs = [P.pin(CODE), release, phase, sealed(PIN, FROZEN_SHA)]
    refs += [P.pin(HERE / name) for name in ("chain.py", "input_replay.py", "PROGRESS_AT_FISCAL136.json")]
    refs.append(P.pin(FAMILY / "preflight.py"))
    return W.code_pins(previous) | {item["path"]: item for item in refs}


def readonly_child(entry, time_limit):
    child = subprocess.run([sys.executable, "-I", "-B", str(HERE / entry)], cwd=P.ROOT, capture_output=True,
                           text=True, timeout=time_limit, check=False)
    need(child.returncode in (0, 75) and not child.stderr, "WAVE31_READONLY_PROBE_REFUSED:" + (child.stdout or child.stderr)[-1600:])
    return json.loads(child.stdout), child.returncode


def live_preflight():
    chain, rc = readonly_child("chain.py", 55)
    need(chain["scope"] == SCOPE and all(chain[name] is False for name in
         ("issued", "production_started", "production_lock_opened", "formal_written")), "WAVE31_PREDECESSOR_RESPONSE_DRIFT")
    if rc == 75:
        raise readiness.Waiting(chain["status"])
    need(chain["status"] == "ACTUAL_RETRY002_FORMAL_CHAIN_VERIFIED", "WAVE31_ACTUAL_FORMAL_PAIR_REQUIRED")
    fresh, rc = readonly_child("input_replay.py", 100)
    frozen, _ = source_contract()
    need(rc == 0 and fresh["native"]["scope"] == SCOPE and fresh["native"]["keys"] == KEYS
         and fresh["formal_books_unchanged"] == chain["joint"]["formal_books"]
         and fresh["scheduler"] == frozen["scheduler"], "WAVE31_CURRENT_D111_OWNER_OR_THREE_BOOKS_CHANGED")
    return chain, fresh


def stage_custody(chain):
    joint = chain["joint"]
    frozen, _ = source_contract()
    need(joint["known_official_appends"] == [MONTH, DAY], "WAVE31_WRONG_FORMAL_EVENT_ORDER")
    return {"fiscal136": {"final": chain["wave30_formal"], "release": chain["wave30_release"]},
            "cross064": {"readback": chain["cross_readback"], "terminal": chain["cross_terminal"],
                         "release": chain["cross_release"]},
            "day05_month29_native": chain["native_pair"], "day05_month29_formal": joint["formal"],
            "day05_month29_formal_wait": joint["post_wait"], "adoption_release": joint["adoption_release"],
            "latest_release": chain["native_release"], "same_inode": chain["same_inode"],
            "cross_release_at": joint["earliest_start"], "current_bookkeeping": {"books": joint["formal_books"]},
            "queue": frozen["queue"] | {"prior": PREVIOUS, "task_identity": frozen["queue"]["identity"]}}


def baseline_view(predecessors, guard, journal):
    source = inspect.getsource(W.baseline_view)
    replacements = (("fiscal134", "fiscal136"), ("day04_month43_formal", "day05_month29_formal"),
                    ("declared_scheduler_dependencies", "declared_D111_dependencies"), ("(51, PREVIOUS, OWNER, [])", "(52, PREVIOUS, OWNER, [])"),
                    ("WAVE30_BASELINE134", "WAVE31_BASELINE136"))
    for old, new in replacements:
        need(source.count(old) == 1, "WAVE31_ORIGINAL_BASELINE_BINDING_SITE_CHANGED:" + old)
        source = source.replace(old, new)
    env = globals().copy()
    exec(compile(source, str(W30_CODE), "exec"), env)
    return env["baseline_view"](predecessors, guard, journal)


def stage_value(chain, fresh, previous):
    frozen, ref = source_contract()
    records = frozen["native_metadata"]
    old_stage = bound(sealed(W30 / "attempt-001/STAGING.json", W30_STAGE_SHA))
    prior = stage_custody(chain)
    baseline, _, appends = baseline_view(prior, previous.GUARD, previous.JOURNAL)
    materials = old_stage["prepared_manifest"]
    need((len(materials), sum(item["bytes"] for item in materials)) == (709, 350760923)
         and records["prepared_bytes"] == 350760923
         and old_stage["metadata_inputs"] == records["prepared_manifest_source"]
         and all(value["ready"] == records["B_annual_2021"] for value in old_stage["expected"].values()),
         "WAVE31_ORIGINAL_WAVE30_PREPARED_OR_B_RECEIPT_CHANGED")
    calendar, expected = {}, {}
    for month, row in records["per_month"].items():
        calendar[month] = {key: row[key] for key in ("keys", "keys_by_bucket", "full_key_sha256")} | {
            "decision_at": row["modeled_decision_at"]}
        expected[month] = {"ready": records["B_annual_2021"], "expected_rows": row["expected_rows_ref_metadata_only"],
                           "year": 2021, "states": row["states"], "frozen_key_sha256": row["sample_key_sha256"],
                           "frozen_sample_count": row["samples"]}
    need(list(expected) == PERIODS and {key: row["keys"] for key, row in calendar.items()} == EXPECTED
         and all(len(row["keys_by_bucket"]) == 64 for row in calendar.values())
         and all(row["frozen_sample_count"] == 2916 for row in expected.values()),
         "WAVE31_64_BUCKET_AND_FIXED_B_SCOPE_DRIFT")
    argv = list(old_stage["native_preflight"]["argv"])
    need(argv[4] == PREVIOUS and fresh["native"]["numeric_body_opens"] == 0
         and fresh["native"]["ready"] == {month: records["B_annual_2021"] for month in PERIODS},
         "WAVE31_ORIGINAL_D111_METADATA_BINDING_CHANGED")
    argv[4] = SCOPE
    controls = {key: old_stage[key] for key in ("policy", "wrapper", "producer", "independent_adapter", "comparator", "caps")}
    return controls | {"scope": SCOPE, "periods": PERIODS, "expected_keys": KEYS, "expected_samples": SAMPLES,
        "source_preflight": ref, "expected": expected, "calendar": calendar, "prepared_manifest": materials,
        "metadata_inputs": old_stage["metadata_inputs"], "predecessors": prior, "shared_lock": prior["same_inode"],
        "baseline": baseline, "known_official_appends": appends, "implementation": P.pin(CODE), "code": code_pins(previous),
        "native_preflight": {"argv": argv, "exit": 0, "stdout": fresh["native"]},
        "readback_module": P.pin(Path(previous.ENGINE.__file__)), "cold_retry": None, "effects": False, "formal_write": False}


def native_stage(previous):
    chain, fresh = live_preflight()
    value = stage_value(chain, fresh, previous)
    resources = runtime()["resources"]()
    need(resources["shared_lock"] == value["shared_lock"] and resources["lock_acquisition_attempted"] is False,
         "WAVE31_SAME_PRODUCTION_INODE_REQUIRED")
    runtime()["available"](resources, value)
    return value


def preview():
    try:
        value = native_stage(original_owner())
    except readiness.Waiting as error:
        result, status = {"status": "WAVE31_PENDING", "reason": str(error)}, 75
    except (AssertionError, OSError, ValueError, RuntimeError, TypeError, KeyError, subprocess.SubprocessError) as error:
        result, status = {"status": "WAVE31_REFUSED_PRESERVE", "reason": str(error)}, 2
    else:
        result, status = {"status": "WAVE31_READ_ONLY_SELECTED_PREDECESSORS_VERIFIED",
                          "predecessors": value["predecessors"], "frozen": value["source_preflight"],
                          "stage_shape": sorted(value)}, 0
    print(json.dumps(result | {"scope": SCOPE, "scope_keys": KEYS, "fixed_samples": SAMPLES, "issued": False,
         "production_started": False, "production_lock_opened": False, "formal_written": False}, ensure_ascii=False))
    return status


if __name__ == "__main__":
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "USE_ORIGINAL_ISOLATED_RUNTIME")
    raise SystemExit(preview() if sys.argv[1:] == ["candidate-preview"] else main())
