"""Independently exercise historical research receipt persistence and the strict dependency gate."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

from research_intake import (
    CASE_FILE, HERE, KIND, REQUIRED_CONTEXT, assess_analysis_dependencies, file_sha, instant, verified_bundle,
)
from build_case import MAP, PROJECT, RESEARCH, SELECTION, digest, p1, stamp


def read(p):
    return json.loads(p.read_bytes())


def synthetic_control(card):
    """Complete hypothetical context for checking individual clock/permission failures."""
    card = {**card, "purpose": "synthetic_gate_control", "instrument_id": "SYNTHETIC:TEST", "listing_mic": "XNAS"}
    at = card["decision_at"]
    before, after = "2021-05-28T20:00:00Z", "2021-05-28T20:01:00Z"
    tick = 1622232000000000000
    context = {
        "historical_project_ingestion": {"card_id": card["card_id"], "received_at": before},
        "research_target_permission": {
            "scope": "analytical_target_only", "approved": True, "instrument_id": card["instrument_id"],
            "recorded_at": before, "effective_at": before, "expires_at": after,
            "account_id": "CONTROL", "policy_id": "CONTROL_POLICY", "allowed_quote_venues": ["XNAS"],
            "quote_max_age_ns": 2*10**9,
        },
        "security_eligibility": {
            "instrument_id": card["instrument_id"], "listing_mic": "XNAS", "eligible": True,
            "recorded_at": before, "valid_from": before, "valid_until": after,
        },
        "market_quote": {
            "instrument_id": card["instrument_id"], "currency": "USD", "venue_mic": "XNAS",
            "entitlement_verified": True, "state": "firm_two_sided", "bid": "20.00", "ask": "20.02",
            "bid_size": 100, "ask_size": 100, "event_unix_ns": tick, "provider_receive_unix_ns": tick+20,
            "project_receive_unix_ns": tick+500,
        },
        "funded_snapshot": {
            "account_id": "CONTROL", "policy_id": "CONTROL_POLICY", "currency": "USD", "snapshot_at": before,
            "recorded_at": at, "positions_verified": True, "risk_limits_satisfied": True, "budget": "100",
            "settled_cash": "80", "already_reserved": "40", "fee_reserve": "1",
        },
        "price_limit": {"instrument_id": card["instrument_id"], "currency": "USD", "buy_cap": "21.00",
                        "recorded_at": before, "expires_at": after},
    }
    changes = (
        ("historical_project_ingestion", "received_at", after, "HISTORICAL_PROJECT_INTAKE_NOT_AVAILABLE"),
        ("research_target_permission", "expires_at", at, "ANALYSIS_PERMISSION_INVALID"),
        ("research_target_permission", "scope", "evaluation_only", "ANALYSIS_PERMISSION_INVALID"),
        ("security_eligibility", "instrument_id", "SYNTHETIC:DIFFERENT", "STRICT_HISTORICAL_ELIGIBILITY_INVALID"),
        ("market_quote", "project_receive_unix_ns", tick+1000000001, "MARKET_QUOTE_INADMISSIBLE_AT_DECISION"),
        ("market_quote", "provider_receive_unix_ns", tick-1, "MARKET_QUOTE_INADMISSIBLE_AT_DECISION"),
        ("market_quote", "entitlement_verified", False, "MARKET_QUOTE_INADMISSIBLE_AT_DECISION"),
        ("market_quote", "ask_size", 0, "MARKET_QUOTE_INADMISSIBLE_AT_DECISION"),
        ("funded_snapshot", "settled_cash", "59", "FUNDS_OR_POSITIONS_INADMISSIBLE_AT_DECISION"),
        ("funded_snapshot", "recorded_at", after, "FUNDS_OR_POSITIONS_INADMISSIBLE_AT_DECISION"),
        ("funded_snapshot", "positions_verified", False, "FUNDS_OR_POSITIONS_INADMISSIBLE_AT_DECISION"),
        ("funded_snapshot", "risk_limits_satisfied", False, "FUNDS_OR_POSITIONS_INADMISSIBLE_AT_DECISION"),
        ("price_limit", "buy_cap", "20.01", "PRICE_ABOVE_OR_OUTSIDE_APPROVED_LIMIT"),
    )
    return card, context, changes


def verify(run):
    checks, commands = [], []

    def check(ok, label):
        if not ok:
            raise ValueError(label)
        checks.append(label)

    def cli(mode, db, *args):
        argv = [sys.executable, "-B", str(HERE / "research_intake.py"), mode, "--db", str(db), *args]
        result = subprocess.run(argv, cwd=PROJECT, capture_output=True, text=True, timeout=30)
        return {"args": argv, "exit": result.returncode, "stderr": result.stderr, "stdout": result.stdout}

    bundle = verified_bundle()
    original = PROJECT / bundle["originating_02_research_target"]["target_file"]["path"]
    original_hash = file_sha(original)
    selection_feedback = MAP / "V1.2中控联调/portal_canonical_acceptance/feedback_canonical_readback/verification.json"
    approved2018 = MAP / "V1.2中控联调/2018_真实反向订单净额验收.json"
    selection2021 = SELECTION / "moderator_score_reproduction_receipt.json"
    prior2018, prior2021, feedback = (read(path) for path in (approved2018, selection2021, selection_feedback))
    check(prior2018["check"]["status"] == "PASS" and prior2018["equal_modeled_book"] is True
          and prior2021["status"] == "PASS_RESEARCH_TARGET_AND_03_REJECTION"
          and prior2021["independent_readback"]["score_rows"] == 13655 and feedback["six_unique_receipts"] is True,
          "existing 2018/2021 research and 02 feedback controls checked, independently of the new receipt")
    card, ctx, mutations = synthetic_control(bundle["card"])
    check(assess_analysis_dependencies(card, ctx) == [], "complete synthetic diagnostic context reaches readiness only")
    for section, key, value, reason in mutations:
        negative = deepcopy(ctx)
        negative[section][key] = value
        check(reason in assess_analysis_dependencies(card, negative), f"synthetic {section}.{key} denied by {reason}")

    db = run / "research_receipts.sqlite3"
    first_request_at = datetime.now(timezone.utc)
    with ThreadPoolExecutor(max_workers=2) as pool:
        writes = list(pool.map(lambda _ : cli("receive", db), range(2)))
    commands.extend(writes)
    check(all(job["exit"] == 0 for job in writes), "two native CLI receive processes completed")
    receipt = json.loads(writes[0]["stdout"])
    check(json.loads(writes[1]["stdout"]) == receipt,
          "two simultaneous native receipts agree on ID, body and actual first intake")
    check(first_request_at <= instant(receipt["received_at"]) <= datetime.now(timezone.utc)
          and instant(receipt["source_archived_at"]) < instant(receipt["received_at"])
          and receipt["historical_project_ingestion_at"] is None, "receive timestamp is first real wall clock, not historical")
    check(receipt["status"] == "RESEARCH_EVIDENCE_ACCEPTED" and receipt["score_security_id"] == "SHARADAR:192581"
          and receipt["decision_at"] == "2021-05-28T20:00:01Z"
          and receipt["original_02_target_id"] == bundle["originating_02_research_target"]["target_id"]
          and "later_production_update" not in bundle["card"]["evidence_ids"],
          "same class and score decision produce one positive research attachment with no future research document")
    check(receipt["analysis_eligibility"] == {
        "status": "NO_ANALYSIS_TARGET", "reasons": list(REQUIRED_CONTEXT.values())
    } and receipt["analysis_target"] is None and receipt["order_target"] is None
          and receipt["order_authorization"] is False
          and all(receipt[k] == "none" for k in ("decision_effect", "score_effect", "target_effect", "training_use")),
          "real research accepted while six true dependencies remain missing")

    def get(front, cutoff):
        response = cli("known", front, "--receipt-id", receipt["receipt_id"], "--known-as-of", cutoff)
        commands.append(response)
        return response

    previous = stamp(instant(receipt["received_at"])-timedelta(microseconds=1))
    known_then = get(db, previous)
    known_at = get(db, receipt["received_at"])
    known_2021 = get(db, receipt["decision_at"])
    check(all(row["exit"] == 0 for row in (known_then, known_at, known_2021))
          and json.loads(known_then["stdout"]) is None and json.loads(known_2021["stdout"]) is None
          and json.loads(known_at["stdout"]) == receipt, "separate CLI reopen checks historical date and exact recording boundary")
    with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as connection:
        check(connection.execute("PRAGMA integrity_check").fetchone() == ("ok",)
              and connection.execute("SELECT kind,COUNT(*) FROM portal_records GROUP BY kind").fetchall() == [(KIND, 1)],
              "one durable annotation row; no order, target or policy tables")
    damaged = run / "tampered.sqlite3"
    shutil.copy2(db, damaged)
    revised = {**receipt, "score_effect": "changed"}
    with closing(sqlite3.connect(damaged)) as connection, connection:
        connection.execute("UPDATE portal_records SET body=? WHERE id=?", (json.dumps(revised), receipt["receipt_id"]))
    tampered = get(damaged, receipt["received_at"])
    check(tampered["exit"] == 1 and "HISTORY_HASH_MISMATCH" in tampered["stderr"], "native receipt hash detects tampered DB")
    spoofed = run / "spoofed_card.json"
    replacement = deepcopy(bundle)
    replacement["card"]["instrument_id"] = "SEC-CIK:0000000001:COMMON"
    replacement["card"].pop("card_id")
    replacement["card"]["card_id"] = digest(replacement["card"])
    spoofed.write_text(json.dumps(replacement))
    try:
        verified_bundle(spoofed)
    except p1.Rejection as exc:
        check(str(exc) == "UNAPPROVED_RESEARCH_CASE_HASH", "self-rehashed replacement card refused")
    else:
        raise ValueError("wrong card accepted")
    check(file_sha(original) == original_hash, "original 02 target file is byte-identical")
    return {
        "status": "PASS_POSITIVE_REAL_RESEARCH_RECEIPT_ANALYSIS_NOT_ADMITTED",
        "receipt": receipt, "checks_passed": len(checks), "checks": checks,
        "native_commands": commands, "db_sha256": file_sha(db), "original_target_sha256": original_hash,
        "matched_existing_checks": [str(path.relative_to(PROJECT)) for path in (approved2018, selection2021, selection_feedback)],
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("run")
    label = ap.parse_args().run
    if label in ("", ".", "..") or Path(label).name != label:
        ap.error("Choose an unused wave14 run directory name")
    run = HERE / label
    run.mkdir()
    result = verify(run)
    (run / "verification.json").write_text(json.dumps(result, ensure_ascii=False, indent=2)+"\n")
    (run / "receipt.json").write_text(json.dumps(result["receipt"], ensure_ascii=False, indent=2)+"\n")
    print(result["status"], result["checks_passed"], len(result["native_commands"]))


if __name__ == "__main__":
    main()
