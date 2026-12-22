"""Validate per-security receipts from the bounded historical 44/2010 B-only runs."""

from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path


SCOPE = "tech265.44.2010"
COMPLETE = {"PRIVATE_B_ONLY_ALL_30_PASSED", "PRIVATE_B_ONLY_PARTIAL_RESULTS_PRESERVED",
            "PRIVATE_B_ONLY_BOTH_PILOTS_REPLAY_PASSED"}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def pin(path):
    data = path.read_bytes()
    return {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()}


def bound(ref, path):
    require(path.resolve() == path and pin(path) == ref, f"Historical B input fingerprint changed: {path}")
    return json.loads(path.read_bytes())


def successful(value):
    return type(value) is int and value == 0


def validate_receipt(path, ref, row, prior):
    value = bound(ref, path)
    native, year, keys = row["native"], row["year"], row["target_keys"]
    home = path.parent
    root = Path(row["output"])
    wait = bound(value["b_wait"], home / "B_WAIT.json")
    launch = bound(value["b_launch"], home / "B_LAUNCH.json")
    stdout = bound(value["b_readback"], home / "b.stdout")
    bound(value["a_ready"], root / "READY.json")
    bound(value["a_native_ready"], root / str(native) / "READY.json")
    require(value["status"] == "PRIVATE_B_ONLY_ORIGINAL_WAIT_PASSED" and value["scope"] == SCOPE and
            (value["native"], value["year"], value["keys"]) == (native, year, keys) and year == "2010" and
            home.name == str(native) and structure_and_readback(row, prior, value, stdout),
            f"Historical B receipt scope, arithmetic or A binding changed: {native}")
    args = [str(native)] if home.parent.parent.name == "batch-002" else ["--sealed-batch", str(native)]
    require(value["b_launch"] == wait["launch"] and value["b_readback"] == wait["stdout"] and
            wait["source"] == "ACTUAL_PARENT_WAIT" and successful(wait["native_exit"]) and successful(value["b_exit"]) and
            wait["stop_reason"] is None and wait["native"] == native and wait["pid"] == launch["pid"] and
            launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == f"{SCOPE}/{native}" and
            Path(launch["cwd"]) == home and launch["argv"][7:] == args and
            datetime.fromisoformat(launch["started_at"]) < datetime.fromisoformat(wait["at"]),
            f"Original historical B launch/wait mismatch: {native}")
    require(value["a_phases"] == launch["producer_a_waits"] == prior["a_phases"] and
            value["a_phases"] and launch["producer_ready"] == row["ready"], f"Original historical A phases changed: {native}")
    for phase in value["a_phases"]:
        path_a = Path(phase["launch"]["path"])
        launch_a = bound(phase["launch"], path_a)
        wait_a = bound(phase["wait"], path_a.with_name("compute.exit.json"))
        require(path_a.parent.name.startswith(f"{native}_segment") and wait_a["source"] == "OWN_SUBPROCESS_WAIT" and
                wait_a["pid"] == launch_a["pid"] == phase["pid"] and wait_a["identity"] == launch_a["identity"] and
                successful(wait_a["native_exit"]) and successful(phase["end_code"]), f"Historical A did not exit successfully: {native}")
    return {"samples": value["samples"], "states": value["frozen_sample_states"], "check_proof": {
        "pid": wait["pid"], "launch": value["b_launch"], "exit": value["b_wait"], "readback": ref,
    }}


def structure_and_readback(row, prior, value, stdout):
    samples, keys = value["samples"], value["keys"]
    states = value["frozen_sample_states"]
    return (row["complete_READY"] and row["ready"] == value["a_ready"] == stdout["scope_ready"] == prior["ready"] and
            prior["native_ready"] == value["a_native_ready"] and value["formal_credit"] == stdout["formal_credit"] == 0 and
            type(samples) is int and samples >= 0 and samples == prior["frozen_b_samples"] and
            states == prior["frozen_sample_states"] and set(states) <= {"FINITE", "SOURCE_NULL", "HELD"} and
            all(type(count) is int and count >= 0 for count in states.values()) and sum(states.values()) == samples and
            stdout["native"] == row["native"] and stdout["status"] == "PRIVATE_ORIGINAL_B_READBACK_PASSED" and
            stdout["formula_calls"] == stdout["opened_original_quote_parts"] == 0 and
            stdout["production_lock_opened"] is False and stdout["production_started"] is False and
            value["counts"] == stdout["result"] == {
                "structure": {"mode": "full", "checked": keys, "expected": keys, "differences": 0},
                "numeric": {"mode": "prespecified_sample", "checked": samples, "expected": samples, "differences": 0},
            })


def accepted_receipts(home, rows):
    accepted = {}
    for result_path in sorted(home.glob("batch-*/RESULT.json")):
        result = json.loads(result_path.read_bytes())
        require(result["status"] in COMPLETE and result["scope"] == SCOPE and result["formal_credit"] == 0,
                "Unexpected B-only batch outcome")
        run = bound(result["run"], result_path.with_name("RUN.json"))
        require(run["production_started"] is False and run["production_lock_opened"] is False and
                run["formal_write"] is False, "B-only batch had a production effect")
        if result_path.parent.name == "batch-002":
            require(run["status"] == "PRIVATE_READ_ONLY_TWO_PILOTS" and result["batch001_result"] == run["batch001_result"],
                    "Pilot replay did not reference the previous real batch")
            bound(run["batch001_result"], home / "batch-001/RESULT.json")
        audit = bound(run["audit"], home / "AUDIT44.json")
        old = {item["native"]: item for item in audit["ready_for_b"]}
        for ref in result["receipts"]:
            path = Path(ref["path"])
            require(path.parent.parent.parent == result_path.parent and path.name == "RECEIPT.json",
                    "B-only receipt outside its completed batch")
            native = int(path.parent.name)
            key = (native, "2010")
            require(key not in accepted, f"Duplicate historical B receipt: {native}")
            lane = int(path.parent.parent.name.removeprefix("lane-"))
            require(1 <= lane <= len(run["queue"]) and native in run["queue"][lane - 1] and
                    json.loads(path.with_name("B_LAUNCH.json").read_bytes())["parent_pid"] == run["pid"],
                    f"Historical B receipt not in the original supervisor queue: {native}")
            owner = Path(old[native]["root"])
            row, = [row for row in rows[key] if Path(row["output"]) == owner]
            accepted[key] = (row, validate_receipt(path, ref, row, old[native]))
    return accepted
