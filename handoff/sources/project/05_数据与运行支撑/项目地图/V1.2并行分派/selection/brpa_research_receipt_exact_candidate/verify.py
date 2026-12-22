"""Verify receipt storage, time visibility, immutable scope and old case compatibility."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))

from candidate_cli import proposed_module
from prepare import (BINDING, CARD_ID, CASE, CASE_ID, HERE, ORIGINAL, PORTAL, ROOT, SELECTION,
                     SOURCE, TARGET_ID, check, digest, document, read, ref, save)

sys.path.insert(0, str(SELECTION))
from judgment_target import clock


def boundary(stamp, delta):
    seconds, nanos = divmod(stamp.nanosecond + delta, 1_000_000_000)
    utc = stamp.second + timedelta(seconds=seconds)
    return f"{utc:%Y-%m-%dT%H:%M:%S}.{nanos:09d}Z"


def recorded_command(argv, cwd, code, verdict=None):
    result = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False)
    text = result.stdout or result.stderr
    try:
        packet = json.loads(text)
    except json.JSONDecodeError:
        packet = text.strip()
    if result.returncode != code or (verdict is not None and verdict not in text):
        raise ValueError({"command": argv, "wanted": [code, verdict],
                          "exit": result.returncode, "output": packet})
    return {"argv": argv, "exit": result.returncode, "packet": packet}


def existing_scope():
    original, proposed = proposed_module()
    old = original.CASE_BINDINGS
    new = proposed["CASE_BINDINGS"]
    check(set(new).difference(old) == {CASE_ID} and all(new[key] == old[key] for key in old),
          "EXISTING_CASE_BINDINGS_CHANGED")
    compared = {}
    for case_id, (location, case_sha, body_sha) in old.items():
        path = ROOT / location
        case = read(path)
        target = case.get("originating_02_research_target") or case["parent"]
        target_id = target.get("target_id") or target["original_02_target_id"]
        args = case_id, case["card"]["card_id"], target_id
        before = original.verify_registration(*args)
        after = proposed["verify_registration"](*args)
        check(digest(path) == case_sha and before == after and document(after)[1] == body_sha,
              "EXISTING_CASE_RESULT_CHANGED")
        compared[case_id] = {"case": ref(path), "receipt_body_sha256": body_sha, "unchanged": True}
    return compared


def verify_identity_refusals():
    _, proposed = proposed_module()
    keys = (
        ("wrong_permanent_id", "same_security", "SHARADAR:121394",
         "BRPA_EXACT_01_02_COMMON_SECURITY_BINDING_MISMATCH"),
        ("wrong_original_cusip", "cusip", "089482104", "BRPA_EXACT_01_02_COMMON_SECURITY_BINDING_MISMATCH"),
        ("wrong_native_source_digest", "native_card", None, "RESEARCH_ARTIFACT_HASH_MISMATCH"),
    )
    actual = read(CASE)
    result = {}
    for label, key, value, expected in keys:
        mutated = deepcopy(actual)
        if value is None:
            mutated["identity"][key]["sha256"] = "0" * 64
        else:
            mutated["identity"][key] = value
        try:
            proposed["brpa_score_identity"](mutated, actual["card"])
        except ValueError as exc:
            check(str(exc) == expected, "WRONG_IDENTITY_REFUSAL_REASON")
            result[label] = {"status": "REJECTED", "reason": str(exc)}
        else:
            raise AssertionError("WRONG_IDENTITY_PASSED")
    return result


def main(run_name):
    check(run_name.startswith("run-") and Path(run_name).name == run_name, "USE_A_NEW_PRIVATE_RUN_DIRECTORY")
    run = HERE / run_name
    run.mkdir()
    state = run / "state"
    state.mkdir()
    unbound = run / "canonical-unbound"
    unbound.mkdir()
    source = {str(path.relative_to(ROOT)): digest(path) for path in (SOURCE, CASE, ORIGINAL)}
    binding = read(BINDING)
    cli = [sys.executable, "-I", "-B", str(HERE / "candidate_cli.py"), "--state-dir", str(state)]
    canonical = [sys.executable, "-B", "-m", "domains.historical_performance.feedback",
                 "--state-dir", str(unbound)]
    rargs = ["receive-research", "--case-id", CASE_ID, "--card-id", CARD_ID, "--target-id", TARGET_ID]
    baseline = recorded_command(canonical + rargs, PORTAL, 2, "RESEARCH_CASE_UNKNOWN")
    check(not list(unbound.iterdir()), "CANONICAL_REFUSAL_WRITES_STATE")
    old = existing_scope()
    before = datetime.now(timezone.utc)
    initial = recorded_command(cli + rargs, PORTAL, 0, "RESEARCH_EVIDENCE_ACCEPTED")
    after = datetime.now(timezone.utc)
    packet = initial["packet"]
    stamp = clock(packet["received_at"])
    received = stamp.second.replace(microsecond=stamp.nanosecond // 1000)
    check(before <= received <= after, "RECEIPT_CLOCK_IS_NOT_ACTUAL_WALL_TIME")
    check({key: value for key, value in packet.items() if key != "received_at"} == binding["expected_body"],
          "RECEIPT_BODY_DIFFERS_FROM_INDEPENDENT_EXPECTATION")

    idem = recorded_command(cli + rargs, PORTAL, 0, "RESEARCH_EVIDENCE_ACCEPTED")
    check(idem["packet"] == packet, "DUPLICATE_RECEIPT_CHANGED")
    read_args = ["read-research", "--receipt-id", packet["receipt_id"], "--as-of"]
    observed = {}
    for name, time, code, verdict in (
        ("historical_decision_cutoff", packet["decision_at"], 2, "RESEARCH_RECEIPT_NOT_VISIBLE"),
        ("one_ns_before_received", boundary(stamp, -1), 2, "RESEARCH_RECEIPT_NOT_VISIBLE"),
        ("at_received_nine_digits", boundary(stamp, 0), 0, "RESEARCH_EVIDENCE_ACCEPTED"),
        ("one_ns_after_received", boundary(stamp, 1), 0, "RESEARCH_EVIDENCE_ACCEPTED"),
        ("equivalent_utc_offset", boundary(stamp, 0).replace("Z", "+00:00"), 0, "RESEARCH_EVIDENCE_ACCEPTED"),
    ):
        proof = recorded_command(cli + read_args + [time], PORTAL, code, verdict)
        check(code != 0 or proof["packet"] == packet, "READ_BACK_CHANGED")
        observed[name] = {"as_of": time, "proof": proof}

    wrong_card = rargs[:]
    wrong_card[4] = "0" * 64
    wrong_target = rargs[:]
    wrong_target[6] = "0" * 64
    wrong = {"card_version": recorded_command(cli + wrong_card, PORTAL, 2, "RESEARCH_CARD_BINDING_MISMATCH"),
             "target_version": recorded_command(cli + wrong_target, PORTAL, 2, "RESEARCH_TARGET_BINDING_MISMATCH")}
    annotation = HERE / "prepared-native-replay/BRPA_ORIGINAL_RESEARCH_ENVELOPE.json"
    strict = recorded_command([sys.executable, "-B", str(SELECTION / "selection.py"),
                               "--judgment-card", str(annotation), "--admission-id", "brpa-no-live-or-retroactive-approval"],
                              ROOT, 2, "ANNOTATION_OR_UNQUALIFIED_CARD")
    db = state / "feedback_receipts.sqlite3"
    with sqlite3.connect(db.as_uri() + "?mode=ro&immutable=1", uri=True) as connection:
        matched = connection.execute("SELECT kind, id, owner, body, digest FROM portal_records").fetchall()
    check(matched == [("01_research_annotation", packet["receipt_id"], "02", *document(packet))],
          "PRIVATE_RESEARCH_RECEIPT_NOT_EXACT_OR_UNIQUE")
    check(list(state.iterdir()) == [db], "UNEXPECTED_PRIVATE_STATE_OBJECT")
    check(all(digest(ROOT / name) == sha for name, sha in source.items()), "SOURCE_BYTES_CHANGED")
    receipt = {"status": "PRIVATE_BRPA_RESEARCH_ANNOTATION_ACCEPTED", "actual_wall_clock_utc": datetime.now(timezone.utc).isoformat(),
               "official_admissions_added": 0, "research_database_rows": 1, "trade_eligible": False,
               "original_registration": baseline, "private_actual_receive": initial, "duplicate": idem, "reads": observed,
               "wrong_versions": wrong, "wrong_identity_or_source": verify_identity_refusals(),
               "strict_original_selection": strict, "old_cases": old,
               "unchanged_source_sha256": source, "private_db": ref(db), "proof_binding": ref(BINDING)}
    save(run / "RESULT.json", receipt)
    print(json.dumps({"status": receipt["status"], "received_at": packet["received_at"],
                      "receipt_id": packet["receipt_id"], "private_db_rows": 1, "original_and_wrong_cases_exit": 2,
                      "strict_02": strict["packet"], "result": ref(run / "RESULT.json")}, ensure_ascii=False))


if __name__ == "__main__":
    main(sys.argv[1])
