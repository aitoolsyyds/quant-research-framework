"""Read the native first-opening custody and replay one genuine WMT observation."""

from argparse import ArgumentParser
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo


HERE = Path(__file__).resolve().parent
PROJECT = next(p for p in HERE.parents if (p / "05_数据与运行支撑/Investment_OS_2.0").is_dir())
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
PART = HERE.parent.parent
RESEARCH = PART / "research"
SELECTION = HERE.parent / "selection.py"
SECURITY = "SHARADAR:199233"
CASE = "SEC-CIK:0000104169:COMMON"


def stamp(value):
    return value.isoformat().replace("+00:00", "Z")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def receipt(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": digest(path)}


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def run(log, cwd, *args, expected=0):
    argv = [sys.executable, "-B", *map(str, args)]
    result = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False)
    log.append({"argv": argv, "cwd": str(cwd), "exit": result.returncode})
    if result.returncode != expected:
        raise RuntimeError(f"{args}: {result.returncode} {result.stdout} {result.stderr}")
    return json.loads(result.stdout)


def verify(folder):
    sys.path[:0] = [str(PORTAL), str(SELECTION.parent)]
    from domains.data_support import close_batches
    from domains.historical_performance.close_observation import next_opening_window
    from domains.opportunities.managed_open_evidence import audit_current
    from domains.user_config import managed_close, managed_open_sources
    import selection

    observed = datetime.now(timezone.utc)
    as_of = stamp(observed)
    registry, data = managed_close.registry_binding()
    origin = data["calendar"]
    opening = next_opening_window(origin, managed_close.sessions(origin, include_previous=True), observed)
    market_open, _ = managed_open_sources.session_times(origin, opening["first_session"])
    assert market_open == opening["first_open_at"]
    opening["first_open_aedt"] = datetime.fromisoformat(market_open).astimezone(
        ZoneInfo("Australia/Melbourne")).isoformat()
    opening["baseline_close_aedt"] = datetime.fromisoformat(opening["baseline_close_at"]).astimezone(
        ZoneInfo("Australia/Melbourne")).isoformat()
    local = PORTAL / "local/data_support"
    control_paths = (registry["path"], local/"quote_batches.sqlite3", PORTAL/"local/opportunities.sqlite3")
    before = [receipt(path) for path in control_paths]
    original = close_batches.read(local, as_of, False, day="2026-12-08")
    mark, = (r for r in original["revisions"] if r["security_id"] == SECURITY)
    assert original["marks_only"] and original["storage_profile"] == "licensed_local_observation"
    assert original["authorized_03_run_id"] is None
    log = []
    prior = stamp(datetime.fromisoformat(mark["registered_at"]) - timedelta(microseconds=1))
    read_args = ("-m", "domains.data_support.close_batches", "read-session", "--state", local)
    before_mark = run(log, PORTAL, *read_args, "--session", "2026-12-08", "--as-of", prior, expected=2)
    at_registration = run(log, PORTAL, *read_args, "--session", "2026-12-08", "--as-of", mark["registered_at"])
    baseline = run(log, PORTAL, *read_args, "--session", opening["baseline_session"], "--as-of", as_of, expected=2)
    assert before_mark["reason"] == baseline["reason"] == "CLOSE_BATCH_NOT_VISIBLE"
    assert at_registration["marks_only"] and mark in at_registration["revisions"]

    policy_path = RESEARCH / "current_common_stock_policy.json"
    policy = json.loads(policy_path.read_text())
    case = policy["known_cases"][CASE]
    packet_path = PROJECT / case["packet"]["path"]
    assert digest(packet_path) == case["packet"]["sha256"] and case["permanent_security_id"] == SECURITY
    packet = json.loads(packet_path.read_text())
    handoff = RESEARCH / "real_handoff.py"
    snapshot = run(log, PROJECT, handoff, "publish", packet_path, "--expected-sha256", packet["input_sha256"],
                   "--as-of", as_of, "--usage", "replay")
    snapshot_path = folder / "WMT_05_REPLAY.json"
    save(snapshot_path, snapshot)
    assert set(snapshot["evidence"]) == {"LISTING", "RECENT_OFFICIAL_ISSUER_EVENT"}
    assert snapshot["execution_eligible"] is False
    cards = {}
    for route in ("value", "short_term"):
        output = run(log, PROJECT, handoff, "judge", snapshot_path,
                     "--expected-sha256", snapshot["snapshot_sha256"], "--path", route,
                     "--policy-id", policy["id"], "--close-state", local)
        card = output["card"]
        assert card["eligible_case"] is True and card["permanent_security_id"] == SECURITY
        assert card["decision"] == "insufficient_evidence" and card["close_reference"] is None
        assert card["execution_eligible"] is False and card["buy_price_cap"] is None
        assert card["issuer_observation"]["first_publication_at"] is None
        card_path = folder / f"WMT_01_{route.upper()}.json"
        save(card_path, output)
        rejection = run(log, PROJECT, SELECTION, "--judgment-card", card_path,
                        "--admission-id", "NO_LIVE_01_02_ADMISSION_EXISTS", expected=2)
        assert rejection["reason"] == "ANNOTATION_OR_UNQUALIFIED_CARD"
        cards[route] = {"artifact": receipt(card_path), "card_id": card["card_id"], "reason_codes": card["reason_codes"],
                        "02_rejection": rejection}

    _, _, _, frozen_batches, _ = selection.load_source()
    period = max(period for _, period in frozen_batches)
    assert (len(frozen_batches), period) == (384, "202512")
    probe = run(log, PORTAL, "-m", "domains.user_config.managed_open_target", "probe",
                "--run", "unregistered-first-opening-readonly-probe", expected=2)
    assert not data["runs"] and probe["status"] == "rejected"
    audit = audit_current()
    assert audit["execution_eligible_display_rows"] == audit["exported_decisions"] == 0
    decision_receipt = (PART / "portal/current_opening_authority_review_candidate/first_decision_schedule_candidate"
                        / "CANONICAL_PORTAL_FIRST_DECISION_READBACK.json")
    decision_read = json.loads(decision_receipt.read_text())
    previous_route = {"receipt": receipt(decision_receipt), "checked_at": decision_read["checked_at"],
                      "status": decision_read["actual_reply"]["status"],
                      "scheduled": decision_read["actual_reply"]["schedule"] is not None}
    after = [receipt(path) for path in control_paths]
    assert before == after
    save(folder/"RESULT.json", {"status": "REAL_WMT_05_01_REVIEW_REPLAY_NATIVE_02_DENIED",
        "observed_at_utc": as_of, "calendar": opening, "earlier_native_portal_first_decision_read": previous_route,
        "native_03_registry": registry["sha256"], "registered_native_runs": len(data["runs"]),
        "native_05_valuation": {"revisions": len(original["revisions"]), "marks_only": original["marks_only"],
                                "wmt_mark": mark, "before_registration": before_mark,
                                "at_registration_visible_revisions": len(at_registration["revisions"]),
                                "baseline_current": baseline},
        "native_01_display": audit, "wmt_original_packet": receipt(packet_path), "review_policy": receipt(policy_path),
        "wmt_05_replay": receipt(snapshot_path), "wmt_01_cards": cards,
        "native_02_frozen_batches": {"batch_count": len(frozen_batches), "latest_period": period},
        "native_02_publisher_probe": probe, "formal_targets_or_orders_created": 0,
        "observed_production_files_sha256_unchanged": before, "native_cli_invocations": log})


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("output", help="New child directory name under this isolated candidate")
    name = parser.parse_args().output
    if not name.startswith("run-") or Path(name).name != name:
        parser.error("output must be a fresh run-* directory name")
    output = HERE / name
    output.mkdir(exist_ok=False)
    verify(output)
