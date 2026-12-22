"""Run the original 05/01/02 readers against one private, pinned 01 policy release."""

from argparse import ArgumentParser
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from shutil import copyfile
import subprocess
import sys
from unittest.mock import patch


HERE = Path(__file__).resolve().parent
PART = HERE.parents[2]
PROJECT = PART.parents[2]
RESEARCH = PART / "research"
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
PRODUCTION_05 = PORTAL / "local/data_support"
POLICY_V2 = "US_XNAS_COMMON_REVIEW_V2"
SOURCE_SHA = "304f7f94f7b68fe3650ee59762151766e28141f6214f04a3b05ec8bb0e440114"
HANDOFF_SHA = "7b3bdda11469cb644e3008e905eede041e95ac254519880bdb4d07b491db7657"
PATHS = ("value", "short_term")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def ref(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": digest(path)}


def save(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def expect(reason, operation):
    try:
        operation()
    except (ValueError, RuntimeError) as error:
        assert str(error) == reason, (reason, str(error))
    else:
        raise AssertionError(f"Missing expected refusal {reason}")
    return reason


def run(output):
    assert digest(RESEARCH/"current_common_stock.py") == SOURCE_SHA
    assert digest(RESEARCH/"real_handoff.py") == HANDOFF_SHA
    for name, directory in (("current_common_stock.py", RESEARCH),
                            ("current_common_stock_policy.json", RESEARCH),
                            ("current_common_stock_policy_v2.json", HERE)):
        copyfile(directory/name, output/name)
    subprocess.run(["patch", "--silent", "--forward", "-i", str(HERE/"current_common_stock.diff"),
                    "current_common_stock.py"], cwd=output, check=True)
    sys.path[:0] = [str(output), str(RESEARCH), str(PORTAL)]
    import current_common_stock as candidate
    import real_handoff as original
    from domains.data_support import close_batches
    from domains.opportunities.managed_open_evidence import audit_current

    assert Path(candidate.__file__) == output/"current_common_stock.py"
    assert Path(original.__file__) == RESEARCH/"real_handoff.py"
    _, policy_sha, _ = candidate.POLICY_VERSIONS[POLICY_V2]
    policy_file = HERE/"current_common_stock_policy_v2.json"
    policy = json.loads(policy_file.read_text())
    assert digest(policy_file) == policy_sha
    proof_file = PROJECT/policy["native_05_rollover_batch"]["path"]
    proof = json.loads(proof_file.read_text())["after"]
    before = tuple(map(ref, (PRODUCTION_05/"quote_batches.sqlite3", PORTAL/"local/opportunities.sqlite3",
                             RESEARCH/"current_common_stock.py", RESEARCH/"current_common_stock_policy.json",
                             PORTAL/"domains/opportunities/current_intake.py")))
    observed = original.stamp(datetime.now(timezone.utc))
    registration = proof["registered_at"]
    first_received = proof["proof"]["source_received_at"]
    one_before = original.stamp(original.utc(registration)-timedelta(microseconds=1))
    old_cutoff = "2026-12-08T06:26:31.095147Z"

    def review(snapshot, route="value", policy_id=POLICY_V2, state=PRODUCTION_05):
        return original.judge(snapshot, snapshot["snapshot_sha256"], route, policy_id=policy_id, close_state=state)

    marks = {}
    for case in policy["known_cases"].values():
        name = case["symbol"]
        packet_path = PROJECT/case["packet"]["path"]
        assert digest(packet_path) == case["packet"]["sha256"]
        packet = json.loads(packet_path.read_text())
        snapshots = {label: original.publish(packet, packet["input_sha256"], at, "replay")
                     for label, at in (("source_received", first_received), ("before_register", one_before),
                                       ("registered", registration), ("now", observed), ("v1_original", old_cutoff))}
        tested = {}
        for label, snapshot in snapshots.items():
            policy_id = candidate.POLICY_ID if label == "v1_original" else POLICY_V2
            card = review(snapshot, policy_id=policy_id)["card"]
            tested[label] = card["close_reference"]
        assert tested["source_received"] is None and tested["before_register"] is None
        assert tested["registered"] == tested["now"]
        assert tested["registered"]["mark_sha256"] == case["mark_binding"]["mark_sha256"]
        assert tested["registered"]["use"] == "valuation_reference_only"
        assert tested["v1_original"]["session_date"] == "2026-12-07"
        assert review(snapshots["now"], policy_id=candidate.POLICY_ID)["card"]["close_reference"] is None
        save(output/f"{name}_05_REPLAY.json", snapshots["now"])
        cards = {}
        for route in PATHS:
            envelope = review(snapshots["now"], route)
            card = envelope["card"]
            assert card["policy_version"] == 2 and card["policy_sha256"] == policy_sha
            assert card["permanent_security_id"] == case["permanent_security_id"] and card["eligible_case"]
            assert card["close_reference"] == tested["registered"] and card["reported_close"] is None
            assert "LICENSED_05_DAILY_MARK_NOT_AVAILABLE" not in card["reason_codes"]
            assert card["decision"] == "insufficient_evidence" and card["execution_eligible"] is False
            assert all(card[key] is None for key in ("buy_price_cap", "firm_ask", "policy_approval",
                       "policy_live_effective_at", "formal_decision_received_at", "analysis_target", "order"))
            artifact = output/f"{name}_01_{route.upper()}.json"
            save(artifact, envelope)
            argv = [sys.executable, "-B", str(PART/"selection/selection.py"), "--judgment-card", str(artifact),
                    "--admission-id", "NO_LIVE_01_02_ADMISSION_EXISTS"]
            result = subprocess.run(argv, cwd=PROJECT, text=True, capture_output=True, check=False)
            reply = json.loads(result.stdout)
            assert result.returncode == 2 and reply["reason"] == "ANNOTATION_OR_UNQUALIFIED_CARD"
            cards[route] = {"artifact": ref(artifact), "card_id": card["card_id"],
                            "reason_codes": card["reason_codes"], "02": {"argv": argv, "exit": 2, "reply": reply}}
        marks[name] = {"snapshot": ref(output/f"{name}_05_REPLAY.json"), "clock_tests": tested, "cards": cards}

    unknown = expect("CLOSE_BATCH_UNKNOWN", lambda: close_batches.source_payload("unregistered-05-batch", observed))
    noncanonical = expect("CURRENT_01_ROLLOVER_REQUIRES_CANONICAL_05",
                          lambda: review(snapshots["now"], state=output))
    unlisted_version = expect("CURRENT_01_POLICY_VERSION_UNSUPPORTED",
                              lambda: review(snapshots["now"], policy_id="US_XNAS_COMMON_REVIEW_V999"))
    altered = output/"untrusted_policy_control.json"
    save(altered, {**policy, "approval": "control-tamper"})
    with patch.dict(candidate.POLICY_VERSIONS, {POLICY_V2: (altered, policy_sha, 2)}):
        changed = expect("CURRENT_01_POLICY_HASH_MISMATCH", lambda: review(snapshots["now"]))
    display = audit_current()
    assert len(display["current_display_only"]) == 4 and display["execution_eligible_display_rows"] == 0
    assert display["exported_decisions"] == 0
    assert all(row["price_reference"]["session_date"] == "2026-12-07" for row in display["current_display_only"])
    assert all(digest(PROJECT/item["path"]) == item["sha256"] for item in before)
    save(output/"RESULT.json", {"status": "TWO_REAL_LICENSED_05_MARKS_ROLLED_TO_PRIVATE_01_REVIEW_02_DENIED",
        "observed_and_candidate_tested_at_utc": observed, "source_first_received_at": first_received,
        "source_registered_at": registration, "source_registered_minus_1us": one_before, "policy": ref(policy_file),
        "policy_patch": ref(HERE/"current_common_stock.diff"), "canonical_source_readback": ref(proof_file),
        "original_05_license": ref(close_batches.LICENSE), "original_05_whitelist": ref(close_batches.AUTHORITY),
        "mark_results": marks, "native_01_display": display, "production_files_unchanged": before,
        "controls": [unknown, noncanonical, unlisted_version, changed], "formal_02_targets": 0, "orders": 0})


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("output", help="Fresh run-* directory name inside this private candidate")
    folder = parser.parse_args().output
    if not folder.startswith("run-") or Path(folder).name != folder:
        parser.error("output must be a new run-* directory name")
    output = HERE/folder
    output.mkdir()
    run(output)
