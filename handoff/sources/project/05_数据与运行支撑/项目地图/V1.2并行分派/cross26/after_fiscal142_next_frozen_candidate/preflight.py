"""Read only the exact eighth frozen Cross26 2017/00 segment after the selected Fiscal142."""
import argparse
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import inspect
import json
import os
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
CROSS = HERE.parent
LANES = CROSS.parent
HISTORICAL = CROSS / "wave23_2017_00_096_104_readonly_candidate/managed_candidate"
FISCAL = LANES / "fiscal/after_fiscal140_next_frozen_candidate"
FISCAL_ATTEMPT = FISCAL / "managed_candidate/attempt-001"
FISCAL_BOARD, FISCAL_RUN = FISCAL_ATTEMPT / "controller_launch", FISCAL_ATTEMPT / "run-001"
DRIVER = FISCAL / "managed_candidate/managed.py"
PUBLISHER = FISCAL / "adoption_candidate/adopt.py"
FINAL = PUBLISHER.with_name("FINAL_READBACK.json")
PAIR = LANES / "monthly/next_after_day909_month667_candidate/formal_after_07_33_candidate/FINAL_READBACK.json"
INDEPENDENT = HISTORICAL / "controller_after_fiscal140_001/terminal-watch-001/INDEPENDENT_TERMINAL_READBACK.json"
OLD_GATE_SHA = "7253b3789e8c2ca81b158d6ac94b7ba337d05b4c799b3dbfa72af076f69d4ba4"
DRIVER_SHA = "e553070eee514bc9ad6850ac1c591df5043019ecc06dbd56f5f34d90113bd5ac"
PUBLISHER_SHA = "9d53a158e02b93d055ef7716527068434c32b4c0ac3c621a865e00c2fadf54e1"
STAGE_SHA = "6ef18f2b2bafcc3bd5ef8399e81d23d3e9ffe0bd47c97b24e7b38a446978b7ae"
ORDER_SHA = "52e1a739d8628176be9cfddc8bc2bef8ba40d0b6af7788e68b242706504e86e7"
LAUNCH_SHA = "da0ecb84268d4175bd1b526bdeb903be37f80d85012869ec48e6b47d65b84396"
PAIR_SHA = "63ff4c54ba721e5190379a8598419fbe2fbf88be05ef26a1ade17ba854ed58a3"
INDEPENDENT_SHA = "db4bdc411c0ee1d4b0916b2bbc754fe337a63111e5c1d34d9001731cbe64ae84"
SCOPE, SEGMENT = "cross26.00.2017", "112_120"
PLAN_SHA = "fb469f95ba8771849cd7552e36a430ad23622cf4c05daae535778468115a2e42"
PREFIX = ["000_008", "016_024", "032_040", "048_056", "064_072", "080_088", "096_104"]
FISCAL_SCOPE = "fiscal162.202109.202110"
PERIODS, FISCAL_COUNTS = ["202109", "202110"], (142, 55_629_828)
FISCAL_KEYS, FISCAL_SAMPLES = 1_005_696, 5_832


def load(path, digest, name):
    data = path.read_bytes()
    need(path.resolve() == path and sha256(data).hexdigest() == digest, "EXACT_PREVIOUS_SOURCE_DRIFT:" + path.name)
    spec = spec_from_file_location(name, path)
    result = module_from_spec(spec)
    sys.modules[name] = result
    spec.loader.exec_module(result)
    return result


def need(value, reason):
    if not value:
        raise ValueError(reason)


def pin_source_function(fn, replacements, **variables):
    code = inspect.getsource(fn)
    for before, after, count in replacements:
        need(code.count(before) == count, "EXACT_DONOR_SOURCE_SITE_DRIFT:" + before)
        code = code.replace(before, after)
    scope = fn.__globals__ | variables
    exec(compile(code, inspect.getsourcefile(fn), "exec"), scope)
    return scope[fn.__name__]


def next_manifest(gate):
    owner = gate.R.R.OWNER_ROOT / gate.R.R.OWNER_PATTERN.format(part=SEGMENT)
    retarget = pin_source_function(gate.original_manifest, (
        ('[*PREFIX, SEGMENT, "112_120"]', '[*PREFIX, SEGMENT, "128_136"]', 1),
        ('"next_segment": "112_120"', '"next_segment": "128_136"', 1),
        ("[96, 104]", "[112, 120]", 2),
        ("15392", "15028", 2),
        ('"2017-05-22", "2017-06-13"', '"2017-06-14", "2017-07-06"', 1),
        ("plans[5]", "plans[6]", 2),
        ('"96": days[:8], "104": days[8:]', '"112": days[:8], "120": days[8:]', 1),
        ('"ordinal": 7', '"ordinal": 8', 1),
        ("SEVENTH_QUEUE", "EIGHTH_QUEUE", 1),
        ("ORIGINAL_096", "ORIGINAL_112", 3),
    ), SEGMENT=SEGMENT, PREFIX=PREFIX, PLAN_SHA=PLAN_SHA, FUTURE_OWNER=owner)
    return retarget()


def retained_prefix(gate, inode, frozen):
    retained = gate.retained_six(inode, frozen | {"prefix": frozen["prefix"][:6]})
    terminal_ref = gate.sealed(HISTORICAL / "attempt-001/NATIVE_TERMINAL_READBACK.json",
                               "2c4ef55893a3ec9f67dc4a28c05ee93de202c8a8b000a4e321c5048d58782334")
    custody = load(LANES / "monthly/next_after_day909_month667_candidate/custody.py",
                   "4251a395de72ded20d567dfda8fd972bacbc24240e07bac9ce0de74a83d10ece", "_known_cross096_independent_receipts")
    fiscal_ref = gate.sealed(gate.FISCAL_FINAL, "50729e8244560a3e883e50503acbb4730dae597c12511381abf2a0697984a668")
    earlier = gate.exact(fiscal_ref)
    prior = {"formal": fiscal_ref, "same_inode_release": earlier["same_inode_release"], "formal_at": earlier["at"]}
    cross, rc = custody.cross_receipts(gate, prior, inode, INDEPENDENT, INDEPENDENT_SHA)
    terminal = gate.exact(terminal_ref)
    need(rc == 0 and cross["native_terminal"] == terminal_ref
         and (terminal["keys"], terminal["fixed_HELD_samples"], terminal["formal_credit"]) == (15392, 18, 0),
         "ACTUAL_SEVENTH_SEGMENT_OR_FISCAL140_CHANGED")
    owner = gate.FUTURE_OWNER
    partial = gate.at_path(cross["actual_AB"]["original_partial_check"], owner / "validation_output/PARTIAL_CHECK.json")
    done = gate.at_path(terminal["completion"], owner / "COMPLETED.json")
    need(partial["complete"] is False and partial["differences"] == 0 and
         (partial["full_keys"], partial["independent_samples"], partial["states"]) == (15392, 18, {"HELD": 15392})
         and done["validated_group"]["proof"]["path"].startswith(str(owner) + "/"),
         "EXACT_SEVENTH_OWNER_PARTIAL_B_RECEIPT_CHANGED")
    gate.O.timestamps(retained["sixth_segment"]["closed_at"], cross["closed_at"])
    return retained | {"seventh_segment": cross | {"completion": terminal["completion"],
                                                  "actual_parent": cross["native_wait"],
                                                  "independent_terminal": cross["independent_readback"]}}


def owner_inventory(gate, frozen, retained):
    queue = gate.exact(frozen["original_queue"])
    future = Path(frozen["native_template"]["future_owner"])
    roots = (gate.R.R.OWNER_ROOT, gate.O.GOAL, gate.O.FACTOR / "本地自动流水线_2026-12-03/other39_cross26")
    observed = {}
    for row in queue["jobs"][len(PREFIX):]:
        part = row["id"]
        left, right = part.split("_")
        ordinary = gate.R.R.OWNER_ROOT / gate.R.R.OWNER_PATTERN.format(part=part)
        matches = {p for root in roots if root.is_dir() for p in root.glob(f"*2017*00*{left}*{right}*")
                   if p.exists() or p.is_symlink()}
        if ordinary.exists() or ordinary.is_symlink():
            matches.add(ordinary)
        archived = Path(row["directory"])
        archive_children = sorted(p.name for p in archived.iterdir())
        observed[part] = {"production_paths": sorted(str(p) for p in matches), "archive_children": archive_children}
    first = next((part for part, entries in observed.items()
                  if not entries["production_paths"] and entries["archive_children"] == ["PLAN.json", "PLAN_REF.json"]), None)
    need(first == SEGMENT and len(retained) >= 7 and not future.exists() and not future.is_symlink()
         and not any(row["production_paths"] or row["archive_children"] != ["PLAN.json", "PLAN_REF.json"] for row in observed.values()),
         "EXISTING_CROSS26_LATER_OWNER_OR_DIFFERENT_FROZEN_QUEUE_PRESERVE")
    return {"next_unclaimed": first, "expected_owner": str(future), "observed_later_scopes": observed}


def selected_fiscal_launch(gate, retained, inode):
    refs = {"driver": gate.sealed(DRIVER, DRIVER_SHA),
            "stage": gate.sealed(FISCAL_ATTEMPT / "STAGING.json", STAGE_SHA),
            "order": gate.sealed(FISCAL_ATTEMPT / "CONTROLLER_ORDER.json", ORDER_SHA),
            "parent": gate.sealed(FISCAL_BOARD / "LAUNCH.json", LAUNCH_SHA),
            "joint": gate.sealed(PAIR, PAIR_SHA),
            "signed_review": gate.sealed(FISCAL / "adoption_candidate/ACTUAL_SIGNED_READBACK_001.json",
                                         "e8b4dd990d9585bf53c28544f691b0ca63b12233dc62687ffa69321618c853cf")}
    stage, order, launch, joint, observed = [gate.exact(refs[k]) for k in ("stage", "order", "parent", "joint", "signed_review")]
    admission, compute, identity = [gate.exact(observed[k]) for k in ("admission", "compute_launch", "compute_identity")]
    argv = [str(gate.VENV), "-I", "-B", "-u", str(DRIVER)]
    seventh = retained["seventh_segment"]
    pred = stage["predecessors"]
    need((stage["scope"], launch["scope"], order["scope"], joint["status"]) ==
         (FISCAL_SCOPE, FISCAL_SCOPE, FISCAL_SCOPE, "NATIVE_PAIR_FORMAL_READBACK_PASSED")
         and observed["scope"] == FISCAL_SCOPE and observed["stage"] == refs["stage"] and observed["order"] == refs["order"]
         and observed["launch"] == refs["parent"] and
         (stage["periods"], stage["expected_keys"], stage["expected_samples"]) == (PERIODS, FISCAL_KEYS, FISCAL_SAMPLES)
         and pred["day07_month33_formal"] == refs["joint"] and pred["latest_release"] == joint["same_inode_release"]
         and pred["cross096"]["native_terminal"] == seventh["native_terminal"]
         and pred["cross096"]["independent_readback"] == seventh["independent_readback"]
         and stage["shared_lock"] == order["shared_lock"] == inode
         and joint["formal_books"] == order["formal_files"] == pred["current_bookkeeping"]["books"]
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["argv"] == argv + ["run", STAGE_SHA, ORDER_SHA]
         and order["staging"] == launch["staged"] == admission["staged"] == refs["stage"]
         and launch["order"] == admission["predecessors"]["controller_order_receipt"] == refs["order"]
         and (launch["pid"], admission["pid"], identity["ppid"], identity["pid"], compute["pid"]) == (423, 423, 423, 493, 493)
         and compute["argv"][:7] == argv + ["child", "compute"] and len(compute["argv"]) == 9
         and compute["argv"][7].isdecimal() and int(compute["argv"][7]) >= 3 and compute["argv"][8] == STAGE_SHA
         and compute["observed_process_identity"] == [identity["pid"], identity["start_identity"]]
         and (identity["inherited_lock_device"], identity["inherited_lock_inode"]) == (inode["device"], inode["inode"]),
         "EXACT_SELECTED_FISCAL142_ORIGINAL_STAGE_ORDER_PARENT_A_AND_JOINT_ANCESTRY_REQUIRED")
    return refs | {"compute_launch": observed["compute_launch"], "compute_identity": observed["compute_identity"],
                   "original_parent_pid": 423, "original_A_pid": 493, "current_books_at_admission": joint["formal_books"]}


def fiscal_checks(gate):
    running = pin_source_function(gate.fiscal_running, (
        ("fbf72a583f3aa356f4233590a34adb03c53792a3a9ceacff1ef3e1632e16304d", DRIVER_SHA, 1),
        ("e9fd9b31d4419820df4cff378ba8fc10612943803ffd4e9046f9dc5b9354ad95", STAGE_SHA, 1),
        ("108d4b37f36d30cb6e2ff419143d771523e62ed3668693408b1e0473745780fb", ORDER_SHA, 1),
        ("f31f3170e6542bacd39a7718ed82060998c344fb35c8bd89f8e5b0ff6d66c444", LAUNCH_SHA, 1),
        ('pred["day06_month31_formal"]', 'pred["day07_month33_formal"]', 1),
        ('CROSS.parent / "monthly/next_after_day908_month666_candidate/managed_day06_month31_candidate/adoption_candidate/FINAL_READBACK.json"', "PAIR", 1),
        ("0abff7ff4402d0228d8a6705b5646fcc68569b888f6f2179e4728735af5d91e2", PAIR_SHA, 1),
        ('pred["cross080"]["terminal"]', 'pred["cross096"]["native_terminal"]', 1),
        ('pred["cross080"]["release"]', 'pred["cross096"]["same_inode_release"]', 1),
        ("WAVE32_", "WAVE33_", 5),
    ), DRIVER=DRIVER, FISCAL_BOARD=FISCAL_BOARD, FISCAL_RUN=FISCAL_RUN, PAIR=PAIR,
       FISCAL_SCOPE=FISCAL_SCOPE, FISCAL_KEYS=FISCAL_KEYS, FISCAL_SAMPLES=FISCAL_SAMPLES, PERIODS=PERIODS)
    verify = pin_source_function(gate.fiscal_final_custody, (
        ('"WAVE32_FISCAL140_READBACK"', '"WAVE33_FISCAL142_READBACK"', 1),
        ('"PASS_FISCAL_202107_202108_OFFICIAL"', '"PASS_FISCAL_202109_202110_OFFICIAL"', 1),
    ), FISCAL_BOARD=FISCAL_BOARD, FISCAL_FINAL=FINAL, FISCAL_COUNTS=FISCAL_COUNTS,
       FISCAL_PUBLISHER=PUBLISHER, FISCAL_PUBLISHER_SHA=PUBLISHER_SHA, PERIODS=PERIODS,
       FISCAL_KEYS=FISCAL_KEYS, FISCAL_SAMPLES=FISCAL_SAMPLES, FISCAL_SCOPE=FISCAL_SCOPE)
    return running, verify


def final_fiscal_gate(gate, retained, inode, books):
    # Read the original commit JSONs only after all native and formal artifacts exist.
    running, verify = fiscal_checks(gate)
    return verify(running(inode, retained["seventh_segment"]), inode, books)


def scheduler_controls(gate):
    slot_ref = gate.sealed(HISTORICAL / "SLOT-attempt-001.json", "9e64f64c707fabd9962b12c542f625af0db2099b6217aba138e0db118b01ee6b")
    old_slot = gate.exact(slot_ref)
    managed_ref = gate.sealed(HISTORICAL / "managed.py", "91de0ef14432e26ddc26a9595dc649f6c3bd6566591f647036d0f2033ea1d3eb")
    donor = gate.sealed(HISTORICAL / "donor.py", "90df86d04a3b1d8aef8382648c07b51ebda3549572d4cb0c8b8dda45a4054c08")
    refs = [old_slot["original_resource_supervisor"], old_slot["original_tail_supervision"]]
    need(all(gate.pin(Path(ref["path"])) == ref for ref in refs), "ORIGINAL_SUPERVISOR_OR_TAIL_MOVED")
    sys.path.insert(0, str(HISTORICAL))
    real = load(Path(managed_ref["path"]), managed_ref["sha256"], "_original_cross096_scheduler_template")
    code = real._code
    need(code.count("(closes - opens).total_seconds() <= 600") == 1 and
         code.count('serial = M.Serial(phased, deadline, expect)') == 1 and
         code.count('C.clock(stage["predecessors"]["formal_at"]) <= opens <= now < closes') == 1,
         "ORIGINAL_SCHEDULER_DEADLINE_AND_WINDOW_DRIFT")
    return {"last_accepted_scheduler": managed_ref, "last_accepted_scheduler_donor": donor, "last_exact_slot": slot_ref,
            "original_resource_supervisor": refs[0], "original_tail_supervision": refs[1],
            "max_seconds": 600, "clock_floor": "current factual Fiscal142 formal_at",
            "dispatch_order": ["compute", "check"], "inherits_same_production_inode": True}


def main(live=False):
    gate = load(HISTORICAL / "gate.py", OLD_GATE_SHA, "_exact_original_cross096_gate")

    def strict_fence(event, args):
        if event == "open" and not isinstance(args[0], int):
            path = Path(os.fsdecode(args[0]))
            need(path.suffix.lower() not in {".npz", ".npy", ".parquet", ".gz", ".zip", ".zst", ".arrow", ".csv"},
                 "CROSS112_NO_NUMERIC_BODY:" + path.name)
        gate.fence(event, args)

    sys.addaudithook(strict_fence)
    fiscal_checks(gate)
    frozen = next_manifest(gate)
    inode = gate.O.same_inode()
    retained = retained_prefix(gate, inode, frozen)
    occupied = owner_inventory(gate, frozen, retained)
    issued = selected_fiscal_launch(gate, retained, inode)
    files, refs, current = gate.R.R.formal_books(inode)
    books = {Path(ref["path"]).name: ref for ref in refs.values()}
    paths = {"actual_parent_wait": FISCAL_BOARD / "WAIT.json", "native_terminal": FISCAL_BOARD / "NATIVE_TERMINAL_READBACK.json",
             "same_inode_release": FISCAL_BOARD / "SAME_INODE_RELEASE.json", "formal142": FINAL}
    if paths["actual_parent_wait"].is_file():
        waited = gate.exact(gate.pin(paths["actual_parent_wait"]))
        gate.O.parent(waited)
        need(waited["pid"] == 423 and waited["launch"] == issued["parent"], "WRONG_FISCAL54_ACTUAL_PARENT_WAIT")
    missing = {name: str(path) for name, path in paths.items() if not path.is_file()}
    cap = frozen["original_caps"]
    disk = {"free_bytes": shutil.disk_usage(Path(occupied["expected_owner"]).parent).free,
            "original_minimum": cap["disk_floor"] + cap["output_bytes"]}
    report = {"status": "WAIT_ACTUAL_WAVE33_FISCAL142_TERMINALS_AND_FORMAL", "manifest": frozen,
              "seven_actual_prefix": retained, "owner_check": occupied, "original_scheduler": scheduler_controls(gate),
              "fiscal54_actual_launch": issued, "formal_axis": current["fiscal_axis_at_observation"],
              "still_required_real_receipts": missing, "current_books": books, "capacity": disk,
              "production_inode_metadata": inode, "raw_or_prepared_numeric_body_opened": False,
              "production_lock_opened": False, "formal_written": False, "production_started": False, "issued": False}
    if missing:
        need(books == issued["current_books_at_admission"], "CURRENT_THREE_BOOKS_CHANGED_BEFORE_ACTUAL_FISCAL142")
        return report, 75
    axis = report["formal_axis"]
    need((axis["accepted_months"], axis["accepted_keys"]) == FISCAL_COUNTS, "ACTUAL_FORMAL_FISCAL142_AXIS_REQUIRED")
    fiscal = final_fiscal_gate(gate, retained, inode, books)
    pids = gate.G.G.G.P.observe(inode) if live else []
    ready = gate.READY if live and not pids else ("WAIT_OTHER_PRODUCTION_INODE_OPENERS" if pids else "WAIT_CONTROLLER_LIVE_PREVIEW")
    if gate.ACTIVE_JOURNAL.exists():
        ready = "WAIT_SHARED_FORMAL_JOURNAL_ACTIVE"
    if disk["free_bytes"] < disk["original_minimum"]:
        ready = "WAIT_ORIGINAL_DISK_FLOOR"
    need(refs == {key: gate.pin(path) for key, path in files.items()} and gate.O.same_inode() == inode,
         "CURRENT_BOOKS_OR_INODE_MOVED_DURING_READBACK")
    return report | {"status": ready, "actual_fiscal142_predecessor": fiscal, "observed_openers": pids}, 0 if ready == gate.READY else 75


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--controller-live", action="store_true")
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ORIGINAL_ISOLATED_READ_ONLY_RUNTIME_REQUIRED")
    try:
        output, code = main(args.controller_live)
    except (ValueError, KeyError, IndexError, TypeError, OSError, AssertionError, AttributeError) as fault:
        output, code = {"status": "REFUSED_READ_ONLY_PRESERVE", "reason": str(fault)}, 2
    print(json.dumps(output, ensure_ascii=False, indent=2))
    raise SystemExit(code)
