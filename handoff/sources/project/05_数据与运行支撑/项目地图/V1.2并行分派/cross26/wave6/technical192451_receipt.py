"""Read the existing technical predecessor and print its unsigned resolution candidate."""

import argparse
import json

import board032 as board


TECH = board.PARALLEL / "technical/wave8"
RUN = TECH / "2010_03_192451"
NATIVE = 192451
SCOPE, REGISTRATION = board.QUEUED[-1]
FINAL = TECH / "EXECUTION_RESULT.json"
SUPERVISOR_LAUNCH = TECH / "EXECUTION_LAUNCH.json"
SUPERVISOR_EXIT = TECH / "EXECUTION_SUPERVISOR_EXIT.json"
JOURNAL = TECH / "TRIALS.jsonl"
READBACK = RUN / "READBACK.json"
COMPUTE = tuple(RUN / f"native/{NATIVE}_segment{i:03}/compute.exit.json" for i in range(1, 7))
CHECK = RUN / f"native/{NATIVE}_isolated_check/check.exit.json"


def same_lock(document, live):
    return all(document[key] == live[key] for key in ("path", "device", "inode"))


def own_terminal(path, phase, argv_tail, live):
    ref = board.pin(path)
    launch_ref = board.pin(path.with_name(f"{phase}.launch.json"))
    actual = board.referenced(ref)
    launch = board.referenced(launch_ref)
    board.require(actual["source"] == "OWN_SUBPROCESS_WAIT"
                  and type(actual["native_exit"]) is int and actual["native_exit"] == 0
                  and actual.get("phase", phase) == phase and actual["reason"] is None,
                  f"TECHNICAL_NATIVE_EXIT_NOT_CLEAN: {path}")
    board.require(actual["pid"] == launch["pid"] and actual["identity"] == launch["identity"]
                  and launch["argv"][-len(argv_tail):] == argv_tail
                  and launch["shared_lock"] == live["path"] and launch["lock_fd_inherited"] is True
                  and type(actual["pid"]) is int and actual["identity"]
                  and actual["pid"] not in live["observed_open_pids"]
                  and board.process_identity(actual["pid"]) != tuple(actual["identity"]),
                  f"TECHNICAL_NATIVE_LAUNCH_OR_RELEASE_MISMATCH: {path}")
    return ref, actual


def schema_probe():
    # The finished 188803 pair tests the same native receipt schema on original files.
    wave7 = TECH.with_name("wave7")
    previous = wave7 / "2010_03_188803"
    compute = sorted((previous / "native").glob("*/compute.exit.json"))
    check = previous / "native/188803_isolated_check/check.exit.json"
    record = dict(completion_evidence=board.pin(wave7 / "EXECUTION_RESULT.json"),
                  native_terminals=dict(compute=[board.pin(p) for p in compute], check=[board.pin(check)]))
    board.verify_completion(record)
    fields = board.referenced(record["native_terminals"]["check"][0])
    return dict(status="PASS_PREVIOUS_NATIVE_PAIR_SCHEMA_ONLY", compute_receipts=len(compute),
                original_check=record["native_terminals"]["check"][0],
                original_check_fields=sorted(fields), actual_source=fields["source"])


def collect():
    live = board.lock_state()
    manifest = board.read(RUN / "PREFLIGHT.json")
    board.require(manifest["native"] == NATIVE and manifest["compute_phases_at_most"] == len(COMPUTE)
                  and manifest["blocks"] == 63 and manifest["component_keys"] == 79632
                  and manifest["prespecified_keys"] == [], "TECHNICAL_FROZEN_SCOPE_CHANGED")
    launch_doc = board.read(SUPERVISOR_LAUNCH)
    journal_pin = board.pin(JOURNAL)
    journal = [json.loads(line) for line in JOURNAL.read_bytes().splitlines()]
    board.require(board.pin(JOURNAL) == journal_pin, "TECHNICAL_JOURNAL_CHANGED_DURING_READ_RETRY")
    lease = journal[0]
    board.require(lease["event"] == "LOCK_ACQUIRED" and same_lock(lease, live)
                  and lease["pid"] == launch_doc["pid"] and lease["identity"] == launch_doc["identity"]
                  and journal[1]["event"] == "CANDIDATE_START" and journal[1]["native"] == NATIVE,
                  "TECHNICAL_LAUNCH_OR_LOCK_MISMATCH")
    board.require(not any(e["event"] == "ERROR" for e in journal), "TECHNICAL_NATIVE_JOURNAL_ERROR")

    terminal_paths = {"compute": COMPUTE, "check": (CHECK,)}
    native = {"compute": [], "check": []}
    native_pids = {"compute": [], "check": []}
    missing = []
    for phase, paths in terminal_paths.items():
        for path in paths:
            if not path.is_file():
                missing.append(str(path))
                continue
            tail = ([str(RUN / "recover.py"), "compute", path.parent.name] if phase == "compute"
                    else [str(TECH / "check_wave3.py"), str(NATIVE)])
            ref, actual = own_terminal(path, phase, tail, live)
            native[phase].append(ref)
            native_pids[phase].append(actual["pid"])

    missing.extend(str(path) for path in (READBACK, SUPERVISOR_EXIT, FINAL) if not path.is_file())
    if missing:
        return 75, dict(status="TECHNICAL_TERMINALS_PENDING", scope=SCOPE, observed_at=board.now(),
                        native_terminals_present=native, native_pids=native_pids,
                        shared_lock=live, missing=missing)

    final_pin = board.pin(FINAL)
    final = board.referenced(final_pin)
    ended = board.read(SUPERVISOR_EXIT)
    result = board.read(READBACK)
    live = board.lock_state()
    board.require(ended["source"] == "OWN_SUBPROCESS_WAIT" and type(ended["exit_code"]) is int
                  and ended["exit_code"] == 0 and ended["pid"] == lease["pid"]
                  and ended["identity"] == lease["identity"] and ended["command"] == launch_doc["command"]
                  and same_lock(lease, live)
                  and board.process_identity(ended["pid"]) != tuple(ended["identity"])
                  and not ({ended["pid"], *native_pids["compute"], *native_pids["check"]}
                           & set(live["observed_open_pids"])), "TECHNICAL_LOCK_RELEASE_UNPROVEN")
    board.require([e["event"] for e in journal[-3:]] ==
                  ["CANDIDATE_READBACK", "ALL_READ_BACK", "LEAVING_LOCK_CONTEXT"]
                  and journal[-3]["evidence"] == board.pin(READBACK)
                  and [e["exit"] for e in journal if e["event"] == "COMPUTE_COMPLETE"] == native["compute"],
                  "TECHNICAL_TERMINAL_JOURNAL_MISMATCH")
    board.require(result["record"]["native"] == NATIVE and result["record"]["keys"] == 79632
                  and result["structure_differences"] == result["numeric_differences"] == 0
                  and result["sampled_keys"] == [], "TECHNICAL_ORIGINAL_READBACK_MISMATCH")
    board.require(final["status"] == "PASS" and final["scope"] == SCOPE.split(".SHARADAR:")[0]
                  and final["native"] == NATIVE and final["preparatory_result"] == board.pin(board.PARALLEL / REGISTRATION)
                  and final["former_lease_released"] is True and final["errors"] == []
                  and final["terminal_supervisor"] == ended and final["actual_acquisition"] == lease
                  and same_lock(final["lock_observed_after_own_release"], live)
                  and final["evidence"]["parent_exit"] == board.pin(SUPERVISOR_EXIT)
                  and final["evidence"]["journal"] == journal_pin
                  and final["batch"]["readback"] == board.pin(READBACK)
                  and final["batch"]["committed_blocks"] == 63,
                  "TECHNICAL_FINAL_RESULT_MISMATCH")
    for phase, refs in native.items():
        board.require([x["exit"] for x in final["batch"]["native_phases"] if x["mode"] == phase] == refs,
                      f"TECHNICAL_FINAL_NATIVE_PINS_MISMATCH: {phase}")
    arithmetic = final["arithmetic"]
    reports = [board.referenced(row["report"]) for row in arithmetic["receipts"]]
    board.require(arithmetic["exit"] == arithmetic["difference_count"] == 0 and arithmetic["comparisons"] == 5292
                  and len(reports) == 2 and all(x["status"] == "PASS_INDEPENDENT_SUPPLEMENT" for x in reports)
                  and (reports[0]["checked_keys"], reports[0]["difference_count"]) == (2268, 0)
                  and (reports[1]["count"], reports[1]["mismatch_count"]) == (3024, 0),
                  "TECHNICAL_INDEPENDENT_SUPPLEMENT_MISMATCH")

    resolution = dict(scope=SCOPE, issuer_chat=None, disposition="NATIVE_COMPLETE_AND_RELEASED",
                      completion_evidence=final_pin, native_terminals=native)
    board.verify_completion(resolution)
    return 0, dict(status="TECHNICAL_UNSIGNED_RESOLUTION_CANDIDATE", observed_at=board.now(),
                   resolution=resolution, native_pids=native_pids, current_shared_lock=live)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schema-probe", action="store_true", help="read the finished 188803 schema example")
    args = parser.parse_args()
    try:
        code, result = (0, schema_probe()) if args.schema_probe else collect()
    except (KeyError, OSError, ValueError, TypeError) as error:
        code, result = 1, dict(status="TECHNICAL_READBACK_REFUSED", reason=str(error))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
