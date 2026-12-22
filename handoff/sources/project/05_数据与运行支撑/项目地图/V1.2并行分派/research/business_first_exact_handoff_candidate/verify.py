"""Read and replay the actual Dec 8 WMT valuation and research, without registering either."""
import csv
from datetime import datetime, timedelta, timezone
from hashlib import file_digest
import json
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent
PARALLEL = HERE.parents[1]
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
ROOT = ENGINE.parents[1]
WAVE26 = PARALLEL / "selection/wave26"
SOURCE = WAVE26 / "WMT_evidence_probe.json"
REGISTERED = (PARALLEL / "portal/dec08_licensed_close_retry_candidate/register-audit-002/RESULT.json")
DAY = "2026-12-08"
SECURITY = "SHARADAR:199233"
SYMBOL = "WMT"
POLICY = "US_XNAS_COMMON_REVIEW_V1"

sys.path.insert(0, str(ENGINE))
from domains.data_support import close_batches
from domains.opportunities import current_intake
from domains.user_config import managed_close
from performance import instant


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as stream:
        return {"path": str(path.relative_to(ROOT)), "sha256": file_digest(stream, "sha256").hexdigest()}


def save(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def invoke(out, label, args, *, cwd=ROOT, exit_code=0, reason=None):
    command = [sys.executable, "-B", *map(str, args)]
    process = subprocess.run(command, cwd=cwd, capture_output=True, text=True, check=False)
    assert process.returncode == exit_code, (label, process.returncode, process.stderr, process.stdout)
    result = json.loads(process.stdout)
    if reason is not None:
        assert (set(result) == {"status", "reason"} and result["status"].lower() == "rejected"
                and result["reason"] == reason), result
    log = out / f"{label}.json"
    save(log, {"argv": command, "cwd": str(cwd), "exit": process.returncode, "result": result})
    return result, pin(log)


def previous(at):
    return (instant(at) - timedelta(microseconds=1)).isoformat()


def close(out):
    root_receipt = read(REGISTERED)
    assert root_receipt["status"] == "ACTUAL_CANONICAL_05_CLOSE_REGISTERED_AND_READ_BACK"
    batch_id, registered = root_receipt["batch_id"], root_receipt["registered_at"]
    authority = close_batches.authority()
    assert authority["allowed_instruments"][SYMBOL] == SECURITY
    approved = authority["batches"][batch_id]
    payload = Path(approved["payload"]["path"])
    receipt = Path(approved["receipt"]["path"])
    for p, expected in ((payload, approved["payload"]), (receipt, approved["receipt"])):
        assert (pin(p)["sha256"], p.stat().st_size) == (expected["sha256"], expected["bytes"])
    first_receipt = read(receipt)
    arrived = first_receipt["response_received_at"]
    assert first_receipt["provider_first_published_at"] is None
    native = ["-m", "domains.data_support.close_batches"]
    inspect = native + ["inspect", "--batch-id", batch_id]
    session = native + ["read-session", "--state", ENGINE / "local/data_support", "--session", DAY]
    _, before_source = invoke(out, "05_before_source", inspect + ["--as-of", previous(arrived)],
                              cwd=ENGINE, exit_code=2, reason="CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED")
    verified, at_source = invoke(out, "05_source", inspect + ["--as-of", arrived], cwd=ENGINE)
    _, before_reg = invoke(out, "05_before_registration", session + ["--as-of", previous(registered)],
                           cwd=ENGINE, exit_code=2, reason="CLOSE_BATCH_NOT_VISIBLE")
    visible, at_reg = invoke(out, "05_registered", session + ["--as-of", registered], cwd=ENGINE)
    with payload.open(newline="") as handle:
        records = csv.DictReader(handle)
        fields = records.fieldnames
        rows = [row for row in records if (row["ticker"], row["date"]) == (SYMBOL, DAY)]
    assert fields == ["ticker", "date", "close", "closeunadj", "volume", "lastupdated"] and len(rows) == 1
    row, = (row for row in visible["revisions"] if row["security_id"] == SECURITY)
    assert (visible["marks_only"] and visible["authorized_03_run_id"] is None
            and instant(row["registered_at"]) == instant(registered)
            and instant(row["first_source_received_at"]) == instant(arrived))
    marks = close_batches.valuation_marks(ENGINE / "local/data_support", day=DAY, as_of=registered)
    observed = marks["provenance"][SECURITY]["observed_at"]
    assert instant(observed) < instant(arrived) < instant(registered)
    assert str(marks["marks"][SECURITY]) == rows[0]["close"]
    return {"registered_at": registered, "source_received_at": arrived, "observed_at": observed,
            "provider_first_published_at": None, "revision": row["revision"], "batch_id": batch_id,
            "row_sha256": row["mark_sha256"], "permission": verified["valuation_basis"],
            "source_fields": fields, "receipt": pin(receipt), "payload": pin(payload),
            "license": pin(close_batches.LICENSE), "active_authority": pin(close_batches.AUTHORITY),
            "original_registered_terminal": pin(REGISTERED),
            "native": [before_source, at_source, before_reg, at_reg]}


def research(out, close_reference):
    current_policy_path = PARALLEL / "research/current_common_stock_policy.json"
    policy = read(current_policy_path)
    assert policy["id"] == POLICY and policy["mark_session"] == "2026-12-07"
    judgment = PARALLEL / "research/real_handoff.py"
    selection = PARALLEL / "selection/selection.py"
    eligible = read(SOURCE)
    registry = managed_close.registry()
    assert eligible["instrument_id"] == "SEC-CIK:0000104169:COMMON"
    snapshots = {}
    commands = []
    rows = read(WAVE26 / "public_capture.json")
    objects = {p.name: p for p in (WAVE26 / "public").glob("*")} if (WAVE26 / "public").is_dir() else {}
    public = read(WAVE26 / "public_readback.json")[SYMBOL]
    issuer = next(r["data"] for r in eligible["versions"]
                  if r["data"]["document_id"] == "RECENT_OFFICIAL_ISSUER_EVENT")
    assert instant(issuer["ingested_at"]) == instant(rows["wmt_results"]["received_at"])
    matching = [pin(path) for path in objects.values() if path.is_file()
                and pin(path)["sha256"] == rows["wmt_results"]["response_sha256"]]
    assert len(matching) == 1, objects
    registered = instant(close_reference["registered_at"])
    cutoffs = {"before_new_mark_registration": (registered - timedelta(microseconds=1)),
               "at_new_mark_registration": registered}
    for label, as_of in cutoffs.items():
        cutoff = as_of.isoformat().replace("+00:00", "Z")
        snapshot, snap_log = invoke(out, f"05_evidence_{label}", [judgment, "publish", SOURCE,
                                    "--expected-sha256", eligible["input_sha256"],
                                    "--as-of", cutoff, "--usage", "replay"])
        assert snapshot["evidence"][issuer["document_id"]]["data"] == issuer
        path = out / f"{label}_snapshot.json"
        save(path, snapshot)
        reply, card_log = invoke(out, f"01_{label}", [judgment, "judge", path,
                             "--expected-sha256", snapshot["snapshot_sha256"], "--path", "short_term",
                             "--policy-id", POLICY, "--close-state", ENGINE / "local/data_support"])
        card = reply["card"]
        assert card["permanent_security_id"] == SECURITY and card["issuer_cik"] == "0000104169"
        assert card["close_reference"] is None and card["firm_ask"] is None and card["ask_size_shares"] is None
        assert (card["decision"] == "insufficient_evidence" and card["analysis_target"] is None
                and card["formal_decision_received_at"] is None)
        snapshots[label] = {"cutoff": cutoff, "card_id": card["card_id"], "eligible_case": card["eligible_case"],
                            "reason_codes": card["reason_codes"], "close_reference": card["close_reference"],
                            "firm_ask": card["firm_ask"], "ask_size_shares": card["ask_size_shares"],
                            "quote_project_received_at": card["quote_project_received_at"]}
        commands += [snap_log, card_log]
        if label == "at_new_mark_registration":
            card_path = out / "WMT_ACTUAL_01_REPLAY.json"
            save(card_path, reply)
            historical, strict_log = invoke(out, "02_strict_actual_card", [selection, "--judgment-card", card_path,
                                            "--admission-id", "NO_REGISTERED_HISTORICAL_ADMISSION"], exit_code=2,
                                            reason="ANNOTATION_OR_UNQUALIFIED_CARD")
            commands.append(strict_log)
    assert not registry["runs"]
    current, current_log = invoke(out, "02_current_target_publisher",
                                  ["-m", "domains.user_config.managed_open_target", "probe", "--run", "0" * 64],
                                  cwd=ENGINE, exit_code=2, reason="OPEN_INPUT_NO_APPROVED_CURRENT_RUN")
    commands.append(current_log)
    return {"issuer": {"source_body": matching[0], "source_receipts": pin(WAVE26 / "public_capture.json"),
                       "document": pin(SOURCE), "sec_accepted_at": public["sec_accepted_local"],
                       "project_received_at": issuer["ingested_at"], "public_first_published_at": issuer["published_at"],
                       "cusip": public["cusip"], "listing_mic": public["listing_mic"]},
            "policy": {"authority": pin(current_policy_path), "program": pin(judgment),
                       "purpose": policy["profile"], "approval": policy["approval"],
                       "live_effective_at": policy["live_effective_at"], "fixed_valuation_day": policy["mark_session"]},
            "original_01_at_later_information_set": snapshots, "original_02_historical": historical,
            "original_02_current_publisher": current, "canonical_current_run_count": len(registry["runs"]),
            "native": commands}


def main():
    out = HERE / sys.argv[1]
    assert out.parent == HERE and out.name.startswith("run-")
    out.mkdir()
    before = [pin(p) for p in (close_batches.AUTHORITY, ENGINE / "local/data_support/quote_batches.sqlite3",
                               ENGINE / "local/opportunities.sqlite3", managed_close.REGISTRY)]
    market = close(out)
    cards = research(out, market)
    assert before == [pin(ROOT / item["path"]) for item in before]
    result = {"status": "WMT_SAME_SECURITY_CLOSE_CONFIRMED_EXECUTABLE_HANDOFF_UNREADY",
              "checked_at": datetime.now(timezone.utc).isoformat(), "security_id": SECURITY, "symbol": SYMBOL,
              "session_date": DAY, "licensed_05_close": market, "research_and_02": cards,
              "next_missing_market_input": {
                  "role": "point_in_time_executable_offer",
                  "venue_mic": "XNAS", "security_id": SECURITY, "instrument_id": "SEC-CIK:0000104169:COMMON",
                  "basis": "unadjusted_USD_per_share",
                  "fields": ["source_record_id", "ask", "ask_size", "observed_at", "available_at",
                             "project_received_at", "valid_until", "quote_status_or_cancellation", "source_permission"],
                  "clock": "observed_at <= available_at <= project_received_at <= decision_at < valid_until",
                  "source_record": None, "source_permission": None, "target": None},
              "formal_writes": 0, "target_count": 0, "outbound_requests": 0}
    save(out / "RESULT.json", result)
    print(out / "RESULT.json")


if __name__ == "__main__":
    main()
