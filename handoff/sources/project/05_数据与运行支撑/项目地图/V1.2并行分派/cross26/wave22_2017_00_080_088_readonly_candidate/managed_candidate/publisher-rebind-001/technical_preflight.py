"""Strictly read-only predecessor and local capacity for frozen TECH265 123136/2014."""
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[2]
CROSS_ENTRY = LANES / "cross26/wave22_2017_00_080_088_readonly_candidate/managed_candidate/gate.py"
OLD_ENTRY = HERE.parent / "latest_custody_candidate/preview.py"
OLD_READBACK = OLD_ENTRY.with_name("ACTUAL_136_PREFLIGHT_003.json")
EXPECTED_STAGE = "57aed694dda52756f65b2ca7a053dc7da53ba37b2d55f0231343d5caf80dbf02"
EXPECTED_DAY_MONTH = "6c751ef9e7ba6ede31b5e84c29e292cdbc2ab59b6e70fd1e8e0dad1c33cec561"
MONTHS = ["202105", "202106"]


def need(ok, label):
    if not ok:
        raise ValueError(label)


def sha(path):
    with path.open("rb") as handle:
        return sha256(handle.read()).hexdigest()


def load(path, digest, name):
    need(path.resolve() == path and sha(path) == digest, "ORIGINAL_CANDIDATE_SOURCE_DRIFT:" + path.name)
    spec = spec_from_file_location(name, path)
    mod = module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def audit(event, args):
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0]))
        need(path.suffix not in {".lock", ".parquet", ".arrow", ".feather", ".npz", ".npy", ".db",
                                 ".sqlite", ".sqlite3", ".zst", ".csv", ".zip", ".gz", ".tar", ".bin"},
             "METADATA_ONLY_REJECTS_BINARY_BODY:" + path.name)


def expected_queue(gate, stage):
    q = stage["predecessors"]["queue"]
    positions = ["fiscal162.202101.202102", "fiscal162.202103.202104",
                 "fiscal162.202105.202106", "fiscal162.202107.202108"]
    revision = gate.Q.sealed(Path(q["effective_config"]["path"]).with_name("READY.json"),
                             "232d52ea7a3fab6e3c2749fbfd82c4ed9e5e5f510aed19a14cd08c7967fef322")
    release = gate.exact(revision)
    rows = [gate.exact(q[key])["tasks"] for key in ("original_config", "effective_config")]
    filtered = [[r for r in table if r["id"] in release["changed79"]] for table in rows]
    need(q["ordinal"] == 52 and q["preceding_formally_accepted_queue_items"] == 51
         and (release["original_config"], release["config"]) == (q["original_config"], q["effective_config"])
         and all(len(order) == 79 and [r["id"] for r in order[49:53]] == positions for order in filtered)
         and q["relevant_order_50_through_53"] == positions
         and filtered[1][51]["dependencies"] == q["declared_D111_dependencies"] == [],
         "D111_EXACT_ORIGINAL_ORDER_REQUIRED")
    return q | {"original_revision": revision}


def validate_138(gate, before, accepted, live, new_index_path):
    c = gate.C
    idx, events, progress = c.INDEX, c.EVENTS, c.PROGRESS
    event = accepted["event"]
    suffix = (json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n").encode()
    need(live[events] == before[events] + suffix and event["task_id"] == gate.Q.F31_SCOPE
         and (event["periods"], event["added_keys"], event["prespecified_numeric_cases"]) ==
         (MONTHS, 951264, 5832), "ONLY_EXACT_WAVE31_EVENT_APPEND_ALLOWED")
    old, new = json.loads(before[idx]), json.loads(live[idx])
    op, np = old.pop("pairs"), new.pop("pairs")
    old.pop("updated_at")
    need(new.pop("updated_at") == event["at"] and old == new and gate.Q.F31_SCOPE not in op
         and set(np) == set(op) | {gate.Q.F31_SCOPE}
         and all(np[key] == row for key, row in op.items())
         and (np[gate.Q.F31_SCOPE]["structure_keys"], np[gate.Q.F31_SCOPE]["prespecified_numeric_cases"])
         == (951264, 5832), "ONLY_EXACT_WAVE31_INDEX_RECORD_ALLOWED")
    old, new = json.loads(before[progress]), json.loads(live[progress])
    oa, na = old.pop(c.AXIS), new.pop(c.AXIS)
    old.pop("at")
    need(new.pop("at") == event["at"] and old == new, "NON_FISCAL_PROGRESS_CHANGED")
    changed = {"accepted_keys", "accepted_periods", "percent", "scope", "latest_receipt"}
    need(set(oa) == set(na) and all(na[k] == v for k, v in oa.items() if k not in changed)
         and (len(oa["accepted_periods"]), oa["accepted_keys"]) == (136, 52692606)
         and na["accepted_periods"] == oa["accepted_periods"] + MONTHS and len(set(na["accepted_periods"])) == 138
         and na["accepted_keys"] == 53643870
         and na["latest_receipt"] == str(new_index_path)
         and abs(na["percent"] - 53643870 / oa["planned_keys"] * 100) < 1e-10
         and na["scope"] == oa["scope"].replace("136 complete months", "138 complete months"),
         "ONLY_EXACT_WAVE31_PROGRESS_APPEND_ALLOWED")


def capacity(entry, contract):
    expected = contract.expectation()
    role = entry.grant_template(expected)
    room = shutil.disk_usage(HERE).free
    reserve = 8 << 30
    local = sum(path.stat().st_blocks * 512 for path in (HERE / "joint_136_baseline").iterdir())
    historical = json.loads((HERE.parent / "ORIGINAL_STORAGE_METADATA_READBACK.json").read_bytes())
    remaining = historical["remaining_keys"]
    owner_present = os.path.lexists(entry.OWNER)
    return {
        "metadata_run_free_bytes": room, "metadata_baseline_allocated_bytes": local,
        "original_one_lane_floor_bytes": reserve + contract.MAX_OUTPUT,
        "free_above_original_execution_floor_bytes": room - reserve - contract.MAX_OUTPUT,
        "current_space_per_historically_reported_remaining_key_after_8GiB": (room - reserve) / remaining,
        "remaining_key_reference": historical["source_statistics_at"],
        "historical_remaining_keys": remaining,
        "original_scope": contract.SCOPE, "full_structure_keys": contract.KEYS, "four_day_blocks": 63,
        "fixed_expected_numeric_samples": 12, "independent_expected": expected["inherited_oracle"],
        "unsigned_role_template": role, "authority_file_present": entry.AUTH.is_file(),
        "slot_file_present": entry.SLOT.is_file(), "new_c140_owner_present": owner_present,
        "product_peak_measurable_now": owner_present and (entry.BOARD / "FINAL_READBACK.json").is_file(),
        "private_2014_quote_or_product_bodies_opened": 0,
    }


def run(mode):
    old = load(OLD_ENTRY, "8f1217915168c46e8b1e9bacb19bf246115248ae439b4ee0a09056819ce27cc2", "_c140_readonly_136")
    sys.addaudithook(old.safe_io)
    sys.addaudithook(audit)
    contract = old.load("contract")
    prior = old.load("predecessor")
    entry = old.load("storage_original_controller")
    context = {"at": datetime.now(timezone.utc).isoformat(), "scope": contract.SCOPE, "production_lock_opened": False,
               "production_started": False, "signed": False, "formal_credit": 0, "formal_written": False}
    if mode == "capacity":
        context["capacity"] = capacity(entry, contract)
        try:
            entry.phase_resources()
        except contract.Pending as error:
            context["original_phase_resource_check"] = str(error)
        else:
            context["original_phase_resource_check"] = "PASSED_ORIGINAL_HOST_CHECK"
        return context | {"status": "PRIVATE_CAPACITY_METADATA_MEASURED"}, 0
    gate = load(CROSS_ENTRY, "ef1d956807dde08f05ef169caaaa67e3ad71f158ee2daaaa87d2a4e2e78d1e2d", "_c140_actual_retry003_handoff")
    c = gate.C
    stage = gate.exact(gate.Q.sealed(gate.FISCAL_HOME / "STAGING.json", EXPECTED_STAGE))
    prior_proof = json.loads(OLD_READBACK.read_bytes())
    need(sha(OLD_READBACK) == "9d20cce99840aefd7e944bb634afd1f4ffaf741f413b5912c82b47fa3b8dc9ec",
         "ORIGINAL_C140_136_READBACK_DRIFT")
    old_baseline = prior_proof["verified_136"]["formal_books"]
    need(stage["predecessors"]["fiscal136"]["final"] == prior_proof["verified_136"]["formal_terminal"]
         and stage["predecessors"]["fiscal136"]["release"] == prior_proof["verified_136"]["release"],
         "WAVE31_MUST_FOLLOW_EXACT_C140_VERIFIED_136")
    q = expected_queue(gate, stage)
    joint_ref = gate.Q.sealed(c.JOINT / "FINAL_READBACK.json", EXPECTED_DAY_MONTH)
    joint = gate.exact(joint_ref)
    joint_books = joint["formal_books"]
    base = {name: (HERE / "joint_136_baseline" / name).read_bytes() for name in c.BOOK_NAMES}
    need(all(sha256(raw).hexdigest() == joint_books[name]["sha256"] and len(raw) == joint_books[name]["bytes"]
             for name, raw in base.items()) and joint_books == stage["baseline"]["fiscal_transaction_files"]
         and joint_books[c.INDEX] == old_baseline[c.INDEX], "EXACT_JOINT_136_SNAPSHOT_MUST_MATCH_SIGNED_BASELINE")
    outer = gate.exact(joint["post_wait"])
    need(joint["scope"] == [c.DAY, c.MONTH] and joint["counts"] == c.AFTER
         and joint["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and outer["native_exit"] == 0
         and outer["source"] == "ACTUAL_PARENT_WAIT" and outer["at"] == joint["at"]
         and stage["predecessors"]["day05_month29_formal"] == joint_ref,
         "EXACT_ACTUAL_DAY05_MONTH29_JOINT_REQUIRED")
    old_event = old_baseline[c.EVENTS]
    prefix = base[c.EVENTS][:old_event["bytes"]]
    tail = base[c.EVENTS][old_event["bytes"]:]
    need(sha256(prefix).hexdigest() == old_event["sha256"]
         and [json.loads(line) for line in tail.splitlines()] == joint["formal_events"],
         "ONLY_DAY05_MONTH29_CAN_FOLLOW_ORIGINAL_C140_136")
    trail = stage["predecessors"]["cross064"]
    cross, release = gate.exact(trail["terminal"]), gate.exact(trail["release"])
    inode = gate.O.same_inode()
    need(joint["cross_predecessor"]["terminal"] == trail["terminal"] and cross["same_inode_release"] == trail["release"]
         and joint["cross_predecessor"]["release"] == trail["release"] and gate.O.closure(release, inode)
         and inode == stage["shared_lock"], "EXACT_CROSS064_PREDECESSOR_AND_INODE_REQUIRED")
    fifth = {"native_terminal": trail["terminal"], "same_inode_release": trail["release"]}
    day_month = {"formal": joint_ref, "formal_books": joint_books, "earliest_start": joint["at"]}
    running = gate.retry003(joint_books, inode, day_month, fifth)
    context.update(D111=q, actual_retry003=running, joint_formal=day_month, inode_metadata=inode)
    waiting = gate.Q.fiscal31_pending()
    live_paths = {name: c.CONTROL / name for name in c.BOOK_NAMES}
    live = {name: gate.pin(path) for name, path in live_paths.items()}
    book = gate.exact(live[c.PROGRESS])
    context["formal_books"] = live
    context["formal_counts"] = ({"fiscal_months": len(book[c.AXIS]["accepted_periods"]),
                                 "fiscal_keys": book[c.AXIS]["accepted_keys"]} |
                                {lane: [book[lane]["accepted_bucket_years"], book[lane]["accepted_keys"]]
                                 for lane in c.AFTER})

    def predecessor():
        if waiting:
            status, code = waiting
            context["active_predecessor"] = status
            if code != 75:
                raise ValueError(status["status"])
            if live != joint_books:
                raise contract.Pending("WAIT_RETRY003_ADOPTION_FINISH_AND_EXACT_THREE_BOOK_READBACK")
            raise contract.Pending("WAIT_ACTUAL_WAVE31_RETRY003_A_B_PARENT_RELEASE_AND_FORMAL_138")
        accepted, code = gate.final_custody(inode, day_month, fifth, running)
        need(code == 0 and accepted["books"] == live, "ATOMIC_WAVE31_FORMAL_RECEIPT_REQUIRED")
        validate_138(gate, base, accepted, {name: path.read_bytes() for name, path in live_paths.items()},
                     live_paths[c.INDEX])
        need(all(gate.pin(path) == live[name] for name, path in live_paths.items()), "FORMAL_BOOKS_MOVED")
        context["actual_verified_138"] = accepted
        # A shared successor may reserve the same inode between formal readback and the next order.
        # This metadata command does not make that business scheduling decision.
        return prior_proof["verified_134"]["wave29_original"] | {
            "same_inode": inode, "latest_successor": accepted,
            "minimum_start": max(accepted["released_at"], accepted["formal_at"], key=datetime.fromisoformat),
        }

    try:
        result, code = old.invoke_original(entry, prior, predecessor)
        return context | {"status": "ORIGINAL_C140_PREVIEW_RETURNED", "result": result}, code
    except contract.Pending as error:
        return context | {"status": "ORIGINAL_C140_PREVIEW_WAITING", "reason": str(error)}, 75


if __name__ == "__main__":
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_METADATA_RUNTIME_REQUIRED")
    need(len(sys.argv) == 2 and sys.argv[1] in {"gate", "capacity"}, "USE_GATE_OR_CAPACITY")
    try:
        body, status = run(sys.argv[1])
    except (ValueError, OSError, AssertionError, KeyError, TypeError) as error:
        body, status = {"status": "METADATA_PREVIEW_REFUSED", "reason": str(error), "formal_credit": 0}, 2
    print(json.dumps(body, ensure_ascii=False, indent=2))
    raise SystemExit(status)
