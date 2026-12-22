"""Bind the Wave29 native fiscal supervisor and exact selected chain to D111 task 51."""
from collections import Counter
from functools import cache
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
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
DONOR = FAMILY.with_name("wave29_next_frozen_candidate") / "managed_candidate"
DONOR_CODE = DONOR / "managed.py"
DONOR_SHA = "123038c0b408b2d5c1253dd46eb11ff50711301584c133e42b892d8ddfca7c5c"
DONOR_RELEASE_SHA = "c1d348f9f79dd288e4bf06a0a8eef1901e61834c05876cfb7957a12ac62cb8db"
SELECTED = FAMILY / "after_cross_day_month_candidate"
PRECHECK = SELECTED / "preflight.py"
PRECHECK_SHA = "189564b74826a76c7047e40dbdd715cc804a7f5c8abb6e0018064e1b828a5f98"
RECOVERY = HERE / "selected_chain.py"
RECOVERY_SHA = "48d9418c2de61a33a85a3df0aa3f27a46d4418240244a0d8ca94a68e3b47c9c4"
CHAIN_RELEASE_SHA = "05287403a843de9f122a55ec992228f67e04694ec22281b747e558e898cb22aa"
PIN = FAMILY / "ACTUAL_PREFLIGHT.json"
FROZEN_SHA = "96385b6a071f02829fbdc41ac9405570a347a4fcf2b01ec9a13ab1b498c83e57"
FAMILY_RELEASE_SHA = "2e28ef867bf454b50d7c343316a85d3769637e01c2f47b1471f9455525261fe9"
HOME = HERE / "attempt-001"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT, STAGING, ORDER = RUN / "output", HOME / "STAGING.json", HOME / "CONTROLLER_ORDER.json"
SCOPE, PERIODS, KEYS, SAMPLES = "fiscal162.202103.202104", ["202103", "202104"], 910116, 5832
EXPECTED = {"202103": 448416, "202104": 461700}
PREVIOUS, BASELINE = "fiscal162.202101.202102", (134, 51_782_490)
OWNER = "ffe830ccf06ba8931c4bf67e9e5fa43d64b8f7bc936fc4d9ca5638cf1dc5f9ae"
DAY, MONTH = "other39-daily6.04.2024", "month61.43.2018"
CHAIN = [PREVIOUS, "cross26.00.2017.segment.048_056", "day04-month43-after-cross048-056", SCOPE]
ORDER_SCHEMA = "WAVE30_FISCAL_CONTROLLER_ORDER_V1"
FISCAL_EVENT = "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"


def load_source(name, path, digest):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("WAVE30_PINNED_SOURCE_DRIFT:" + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        del sys.modules[name]
        raise
    return module


def load_donor():
    transient = ("managed", "preflight", "custody")
    saved = {name: sys.modules.pop(name, None) for name in transient}
    search = sys.path[:]
    try:
        return load_source("_wave30_pinned_wave29_native", DONOR_CODE, DONOR_SHA)
    finally:
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module
        sys.path[:] = search


donor = load_donor()
P = donor.P
for name in ("INHERITED", "readiness", "WINDOW", "staged_source", "OLD_CODE", "OLD_SHA", "BORROW", "BORROW_SHA"):
    globals()[name] = getattr(donor, name)


def reuse(fn):
    def relabel(value):
        if isinstance(value, CodeType):
            return value.replace(co_consts=relabel(value.co_consts))
        if isinstance(value, tuple):
            return tuple(relabel(item) for item in value)
        if isinstance(value, str):
            return value.replace("WAVE29_", "WAVE30_").replace("wave29_scope", "wave30_scope")
        return value

    item = FunctionType(relabel(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    item.__kwdefaults__ = fn.__kwdefaults__
    return item


for name in donor.prior_runtime.W27.W26.W25.W24.BORROWED:
    if name not in {"runtime", "pinned_module"}:
        globals()[name] = reuse(getattr(donor, name))
verify_month_buckets = reuse(donor.verify_month_buckets)
original_runtime = reuse(donor.original_runtime)
runtime = cache(reuse(donor.runtime.__wrapped__))
pinned_module = load_source
original_owner = donor.original_owner


def sealed(path, digest):
    ref = P.pin(path)
    need(path.resolve() == path and ref["sha256"] == digest, "WAVE30_SEALED_INPUT_DRIFT:" + path.name)
    return ref


def source_contract():
    ref = sealed(PIN, FROZEN_SHA)
    manifest = bound(sealed(FAMILY / "RELEASE.json", FAMILY_RELEASE_SHA))
    need(manifest["scope"] == SCOPE and manifest["ordinal"] == 51 and manifest["files"]["ACTUAL_PREFLIGHT.json"] == ref,
         "WAVE30_ORIGINAL_TASK_51_FREEZE_DRIFT")
    return bound(ref), ref


def chain_sources():
    ref = sealed(SELECTED / "RELEASE.json", CHAIN_RELEASE_SHA)
    entry = sealed(PRECHECK, PRECHECK_SHA)
    value = bound(ref)
    need(value["scope"] == SCOPE and value["order"] == CHAIN and value["files"]["preflight.py"] == entry,
         "WAVE30_SELECTED_CHAIN_RELEASE_DRIFT")
    return ref, entry, sealed(RECOVERY, RECOVERY_SHA)


def code_pins(previous):
    chain_ref, entry, recovery = chain_sources()
    frozen, freeze = source_contract()
    donor_release = sealed(DONOR / "RELEASE.json", DONOR_RELEASE_SHA)
    adopted = bound(donor_release)
    need(adopted["scope"] == PREVIOUS and adopted["files"]["managed.py"] == sealed(DONOR_CODE, DONOR_SHA)
         and adopted["files"]["custody.py"] == P.pin(DONOR / "custody.py"), "WAVE30_WAVE29_NATIVE_CODE_PIN_DRIFT")
    refs = [P.pin(CODE), chain_ref, entry, recovery, freeze, donor_release,
            sealed(FAMILY / "RELEASE.json", FAMILY_RELEASE_SHA), frozen["reused_fiscal_receipt_code"]]
    return donor.code_pins(previous) | {item["path"]: item for item in refs}


def live_preflight():
    frozen, _ = source_contract()
    _, _, entry = chain_sources()
    child = subprocess.run([sys.executable, "-I", "-B", entry["path"]], cwd=P.ROOT,
                           capture_output=True, text=True, timeout=150, check=False)
    need(not child.stderr and child.returncode in (0, 75), "WAVE30_SELECTED_CHAIN_REFUSED:" + (child.stdout or child.stderr)[-1700:])
    result = json.loads(child.stdout)
    need(result["scope"] == SCOPE and result["controller_selected_order"] == CHAIN
         and result["original_D111_scheduler_dependencies"] == [] and result["original_frozen_readonly_entry"] ==
         bound(sealed(FAMILY / "RELEASE.json", FAMILY_RELEASE_SHA))["files"]["preflight.py"]
         and all(result[name] is False for name in ("issued", "production_started", "production_lock_opened", "formal_written")),
         "WAVE30_SELECTED_CHAIN_RESPONSE_DRIFT")
    if child.returncode == 75:
        raise readiness.Waiting(result["status"])
    selected = result["unsigned_inputs"]
    need(result["status"] == "SELECTED_ACTUAL_CHAIN_VERIFIED_UNSIGNED_INPUTS_ONLY" and selected["scope"] == SCOPE
         and result["current_fiscal"] == list(BASELINE) and selected["native_metadata"] == frozen["native_metadata"]
         and selected["D111_queue"] == frozen["D111_queue"], "WAVE30_SELECTED_CHAIN_FROZEN_SCOPE_CHANGED")
    return selected


def stage_custody(chain):
    joint = chain["original_joint_journal_ancestry"]
    files = chain["formal_books"]
    ancestry = joint["ancestor_books"]
    after = joint["current_books"]
    final = bound(chain["day04_month43_formal"])
    wave29_final = bound(chain["wave29"]["final"])
    need(joint["fiscal_months"] == BASELINE[0] and joint["fiscal_keys"] == BASELINE[1]
         and joint["fiscal_index_byte_identical"] is True
         and joint["progress_and_events_original_reducer_byte_identical"] is True
         and joint["unrelated_progress_unchanged"] is True
         and joint["lifecycle_effects"] is False and after == files == final["formal_books"]
         and ancestry == wave29_final["formal_books"] and final["scope"] == [DAY, MONTH]
         and chain["same_inode_predecessor_release"] == final["same_inode_release"]
         and chain["earliest_by_predecessor"] == final["at"]
         and [row["slots"] for row in joint["ordered_events"]] == [[MONTH], [DAY]],
         "WAVE30_FINAL_DAY_MONTH_AND_ANCESTRAL134_DRIFT")
    release = bound(chain["same_inode_predecessor_release"])
    need(readiness.inode(release) == chain["recorded_previous_inode"]
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True, "WAVE30_LATEST_SUCCESSFUL_SAME_INODE_RELEASE_REQUIRED")
    readiness.ordered(chain["wave29"]["formal_at"], chain["cross048"]["closed_at"],
                      release["closed_at"], chain["earliest_by_predecessor"])
    # The old progress/events paths now contain the post-day/month state.
    # Keep only old digests here; inherited retained_refs must bind the live books.
    return {"fiscal134": chain["wave29"], "cross048": chain["cross048"],
            "day04_month43_formal": chain["day04_month43_formal"], "latest_release": chain["same_inode_predecessor_release"],
            "same_inode": chain["recorded_previous_inode"], "cross_release_at": chain["earliest_by_predecessor"],
            "current_bookkeeping": {"books": files}, "queue": chain["D111_queue"],
            "joint_proof": {"source": chain["joint_adoption_source"], "ancestor_formal_sha256": {
                name: item["sha256"] for name, item in ancestry.items()}, "ordered_events": joint["ordered_events"],
                "admitted_prior_progress_copy": chain["admitted_prior_progress_copy"]}}


def baseline_view(predecessors, guard, journal):
    fiscal = predecessors["fiscal134"]
    queue = predecessors["queue"]
    frozen, _ = source_contract()
    native = frozen["native_metadata"]
    row = native["scheduler_row"]
    final = bound(fiscal["final"])
    formal = bound(final["formal_receipt"])
    terminal = bound(formal["actual_native_terminal"])
    books = predecessors["current_bookkeeping"]["books"]
    base = {"fiscal_transaction_files": books, "fiscal_index": books[guard.INDEX],
            "official_months": BASELINE[0], "official_keys": BASELINE[1], "task_identity": OWNER,
            "original_state": row["state"], "original_attempts": row["compute_attempts"],
            "original_output": native["original_output_absent"], "original_attempt": native["original_attempt_absent"],
            "prior_formal_receipt": final["formal_receipt"], "prior_terminal_readback": formal["actual_native_terminal"],
            "prior_same_lock_release": fiscal["release"]}
    raw = guard.capture(base, journal)
    progress, index = json.loads(raw[guard.PROGRESS]), json.loads(raw[guard.INDEX])
    axis = progress["FISCAL162_formal_axis_current"]
    ending = index["pairs"][PREVIOUS]["recovery"]
    seen = [entry for line in raw[guard.EVENTS].splitlines()
            if (entry := json.loads(line)).get("event") == FISCAL_EVENT and entry["task_id"] in (PREVIOUS, SCOPE)]
    need((len(axis["accepted_periods"]), axis["accepted_keys"]) == BASELINE and SCOPE not in index["pairs"]
         and set(PERIODS).isdisjoint(axis["accepted_periods"]) and seen == [final["formal_event"]]
         and seen[0]["standalone_recovery"] == ending
         and ending["verification"] == terminal["production_verification"]
         and (queue["ordinal"], queue["prior"], queue["task_identity"]["new"], queue["declared_scheduler_dependencies"]) ==
         (51, PREVIOUS, OWNER, [])
         and (row["identity"], row["state"], row["phase"], row["compute_attempts"], row["check_attempts"], row["calculated"]) ==
         (OWNER, "pending", "compute", 0, 0, 0) and formal["formal_index"] == books[guard.INDEX],
         "WAVE30_BASELINE134_OWNER_AND_UNIQUE_FISCAL_EVENT_REQUIRED")
    base["prior_pair_formal_identity"] = ending["independent_recovery_identity"]
    base["previously_accepted"] = {key: value["recovery"]["independent_recovery_identity"]
                                   for key, value in index["pairs"].items() if
                                   value.get("recovery", {}).get("independent_recovery_identity")}
    return base, raw, {"formal_pair": predecessors["day04_month43_formal"], "exact_appends": [MONTH, DAY]}


def stage_value(chain, previous):
    frozen, ref = source_contract()
    records = frozen["native_metadata"]
    old = donor.source_contract()
    fiscal = bound(chain["wave29"]["final"])
    terminal = bound(fiscal["native_readback"])
    original_stage = bound(terminal["staging"])
    materials = old["A_metadata"]["frozen_members"]
    prior = stage_custody(chain)
    baseline, _, appends = baseline_view(prior, previous.GUARD, previous.JOURNAL)
    controls = {key: original_stage[key] for key in ("policy", "wrapper", "producer", "independent_adapter", "comparator", "caps")}
    need(len(materials) == len({item["path"] for item in materials}) == records["same_prepared_members_as_Wave29"] == 709
         and sum(item["bytes"] for item in materials) == records["prepared_bytes"] == 350760923
         and original_stage["prepared_manifest"] == materials and original_stage["metadata_inputs"] == records["prepared_manifest_source"]
         and records["B_annual_2021"] == old["B_metadata"]["annual_2021"]
         and records["A_scope"] == old["A_metadata"]["D111_code"] and records["A_frozen_entry"] == old["A_metadata"]["D111_entry"],
         "WAVE30_WAVE29_ORIGINAL_KERNEL_AND_709_PARTS_OR_2021_ORACLE_CHANGED")
    expected, calendar = {}, {}
    for period, data in records["per_month"].items():
        expected[period] = {"ready": records["B_annual_2021"], "expected_rows": data["expected_rows_ref_metadata_only"],
                            "year": 2021, "states": data["states"], "frozen_key_sha256": data["sample_key_sha256"],
                            "frozen_sample_count": data["samples"]}
        calendar[period] = {key: data[key] for key in ("keys", "keys_by_bucket", "full_key_sha256")} | {
            "decision_at": data["modeled_decision_at"]}
    need(list(expected) == PERIODS and {p: row["keys"] for p, row in calendar.items()} == EXPECTED
         and all(len(row["keys_by_bucket"]) == 64 for row in calendar.values())
         and [row["frozen_sample_count"] for row in expected.values()] == [2916, 2916],
         "WAVE30_STAGED_64_BUCKETS_AND_ORIGINAL_5832_SAMPLES_DRIFT")
    replay = bound(bound(sealed(FAMILY / "RELEASE.json", FAMILY_RELEASE_SHA))["files"]["ORIGINAL_D111_REPLAY.json"])
    need(replay["native"]["scope"] == SCOPE and replay["native"]["keys"] == KEYS and replay["native"]["numeric_body_opens"] == 0,
         "WAVE30_ORIGINAL_D111_PREVIEW_NOT_READ_ONLY")
    argv = list(old["native_preflight"]["argv"])
    need(argv[4] == PREVIOUS, "WAVE30_ORIGINAL_PREFLIGHT_ARGV_SITE_DRIFT")
    argv[4] = SCOPE
    return controls | {"scope": SCOPE, "periods": PERIODS, "expected_keys": KEYS, "expected_samples": SAMPLES,
        "source_preflight": ref, "expected": expected, "calendar": calendar, "prepared_manifest": materials,
        "metadata_inputs": records["prepared_manifest_source"], "predecessors": prior, "shared_lock": prior["same_inode"],
        "baseline": baseline, "known_official_appends": appends, "implementation": P.pin(CODE),
        "code": code_pins(previous), "native_preflight": {"argv": argv, "exit": 0, "stdout": replay["native"]},
        "readback_module": P.pin(Path(previous.ENGINE.__file__)), "cold_retry": None,
        "effects": False, "formal_write": False}


def native_stage(previous):
    offer = live_preflight()
    value = stage_value(offer, previous)
    res = runtime()["resources"]()
    need(res["shared_lock"] == value["shared_lock"] and res["lock_acquisition_attempted"] is False,
         "WAVE30_ACTUAL_PRODUCTION_INODE_MOVED")
    runtime()["available"](res, value)
    return value


def preview():
    try:
        value = native_stage(original_owner())
    except readiness.Waiting as error:
        result, code = {"status": "WAVE30_PENDING", "reason": str(error)}, 75
    except (ValueError, OSError, KeyError, TypeError, RuntimeError, AssertionError, subprocess.SubprocessError) as error:
        result, code = {"status": "WAVE30_REFUSED_PRESERVE", "reason": str(error)}, 2
    else:
        result, code = {"status": "WAVE30_READ_ONLY_SELECTED_PREDECESSORS_VERIFIED",
                        "predecessors": value["predecessors"], "frozen": value["source_preflight"]}, 0
    print(json.dumps(result | {"scope": SCOPE, "scope_keys": KEYS, "fixed_samples": SAMPLES,
        "production_predecessor_order": CHAIN[:-1], "issued": False, "production_started": False,
        "production_lock_opened": False, "formal_written": False}, ensure_ascii=False))
    return code


if __name__ == "__main__":
    raise SystemExit(preview() if sys.argv[1:] == ["candidate-preview"] else main())
