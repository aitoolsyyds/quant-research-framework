"""Bound one real BRPA source, 01 research version and original 02 target without trade submission."""

import argparse
import csv
from hashlib import file_digest
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
SEL = HERE.parent
LANES = SEL.parent
ROOT = LANES.parents[2]
OS = ROOT / "05_数据与运行支撑/Investment_OS_2.0"
DATA = ROOT / "因子研究与量化选股/研究数据"
FREE = DATA / "纳斯达克免费数据获取_2026-11-30"
NATIVE01 = LANES / "research/wave23/audit.py"
ARCHIVE01 = NATIVE01.parent / "moderator_20261208_1424"
TARGET02 = ROOT / "02_因子研究与量化选股/V1.2选股制作/build_p1_target.py"
NATIVE02 = SEL / "selection.py"
BASE_TARGET = SEL / "candidates/AssetGrowth-202104.json"
SEC = SEL / "wave35/sec_13f_2021q1.pdf"
STATE05 = OS / "local/data_support/quote_batches.sqlite3"
SID = "SHARADAR:121393"
DECISION = "2021-04-30T20:00:01Z"
OPEN = "2021-05-03T13:30:00Z"
CASE = "brpa-charter-extension-202104"

sys.path[:0] = [str(SEL), str(OS)]
import selection
from domains.data_support import close_batches, managed_open_market
from domains.user_config import managed_open_sources


def need(value, reason):
    if not value:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as stream:
        return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_digest(stream, "sha256").hexdigest()}


def load(path, name):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def result(argv, cwd, code, reason):
    proc = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False, timeout=25)
    value = json.loads(proc.stdout) if proc.stdout else None
    need(proc.returncode == code and isinstance(value, dict) and value["reason"] == reason,
         "UNEXPECTED_ORIGINAL_CLI_GATE:" + str(value) + ":" + proc.stderr[-300:])
    return {"argv": list(map(str, argv)), "exit": proc.returncode, "reply": value, "stderr": proc.stderr}


def refused(call, reason):
    try:
        call()
    except ValueError as error:
        need(str(error) == reason, "UNEXPECTED_CURRENT_GATE:" + str(error))
        return {"status": "rejected", "reason": str(error)}
    raise ValueError("ORIGINAL_GATE_ADMITTED_UNAPPROVED:" + reason)


def original_rows():
    notes = FREE / "price_manifest.jsonl"
    archived = {"raw": None, "split": None}
    for line in notes.read_bytes().splitlines():
        if b'"symbol": "NRXP"' not in line:
            continue
        row = json.loads(line)
        if row["adjustment_mode"] not in archived or row["status"] != "downloaded":
            continue
        need(archived[row["adjustment_mode"]] is None, "ORIGINAL_KIBOT_DUPLICATE_MODE")
        path = Path(row["path"])
        need(pin(path) == {k: row[k] for k in ("path", "bytes", "sha256")}
             and row["license_status"] == "vendor_license_internal_use_archive_no_redistribution"
             and row["research_status"] == "QUARANTINED_PENDING_IDENTITY_ELIGIBILITY_AND_CROSS_MODE_QA"
             and row["timestamp_semantics"] == "session_date_America/New_York_not_publication_time"
             and selection.instant(row["downloaded_at_utc"]) > selection.instant(OPEN), "ORIGINAL_KIBOT_USE_AND_INTAKE_BOUNDARY")
        with path.open() as f:
            selected = [r for r in csv.DictReader(f, fieldnames=row["columns"])
                        if r["date"] in {"04/30/2021", "05/03/2021"}]
        need(len(selected) == 2, "REQUIRED_NATIVE_DAILY_RECORDS_MISSING")
        archived[row["adjustment_mode"]] = {"object": pin(path), "downloaded_at": row["downloaded_at_utc"],
            "records": selected, "permission": row["license_status"], "status": row["research_status"], "clock": row["timestamp_semantics"]}
    need(all(archived.values()) and archived["raw"]["records"] == archived["split"]["records"], "KIBOT_RAW_SPLIT_DAY_ROWS_DRIFT")
    closes, opens = archived["raw"]["records"]
    need((closes["close"], closes["volume"], opens["open"], opens["volume"]) == ("38.7", "6766", "40.85", "8488"),
         "ACTUAL_LOCAL_DAILY_ISSUE_ROW_VALUES_DIFFER")
    original = SEL / "wave2/moderator_recheck/label_overlay.json"
    mark = read(original)["endpoints"][0]
    need(mark["exact_effective_ticker"] == "BRPA" and mark["exact_effective_cusip"] == "089482103"
         and str(mark["inferred_2021_nominal_open"]) == opens["open"]
         and selection.instant(mark["open_at_utc"]) == selection.instant(OPEN),
         "TWO_PRICE_SOURCE_IDENTITIES_DISAGREE")
    listing = subprocess.run(["pdftotext", "-layout", str(SEC), "-"], check=True, capture_output=True, text=True, timeout=10)
    need(pin(SEC)["sha256"] == "46a5318e425a18a19e043815165d3761bc505b8d07c5e4fadd4567443b2a5927", "SEALED_SEC_ORIGINAL_DRIFT")
    identities = {''.join(row.split()[:3]): row.strip() for row in listing.stdout.splitlines()
                  if row.startswith("089482 ") and "BIG ROCK PARTNERS" in row}
    need(set(identities) == {"089482103", "089482111", "089482129", "089482202"}
            and "COM" in identities["089482103"] and "UNIT" in identities["089482202"], "HISTORICAL_SECURITY_CLASS_DRIFT")
    return {"authorized_use": "internal archived daily context only; limited by original compatibility quarantine",
            "archived_quotes": archived, "provider_manifest": pin(notes), "frozen_open": mark, "frozen_open_ref": pin(original),
            "historical_issue_identity": identities, "historical_reporting_source": pin(SEC),
            "displayed_executable_sell_price": None, "displayed_executable_quantity": None,
            "actual_market_feed_messages_received_by_decision": None}


def original_05(out, target):
    authority = close_batches.authority()
    need(authority["valuation_basis"] == "split_normalized_daily_close" and SID not in authority["allowed_instruments"].values(),
         "BRPA_CURRENT_MARK_COVERAGE_CHANGED")
    own = out / "05_state"
    own.mkdir()
    shutil.copyfile(STATE05, own / STATE05.name)
    before = pin(STATE05)
    need(pin(own / STATE05.name)["sha256"] == before["sha256"], "CANONICAL_SNAPSHOT_MISMATCH")
    args = [sys.executable, "-B", "-m", "domains.data_support.close_batches",
            "read-session", "--as-of", DECISION, "--session", "2021-04-30", "--state", own]
    read05 = result(args, OS, 2, "CLOSE_BATCH_NOT_VISIBLE")
    feed = refused(lambda: managed_open_market.feed_authority(authority, {}), "05_OPEN_NO_APPROVED_ORIGINAL_OPEN_FEED")
    authority05 = refused(lambda: managed_open_sources.run_approval(OS / "local", target["target_id"]),
                          "OPEN_INPUT_NO_APPROVED_CURRENT_RUN")
    need(pin(STATE05) == before, "ORIGINAL_05_STATE_CHANGED")
    return {"authority": pin(Path(close_batches.__file__).with_name("close_batch_authority.json")), "db_source": before,
            "native_at_actual_decision": read05, "native_open_feed": feed, "native_live_approval": authority05}


def primary_01(out):
    incumbent = read(ARCHIVE01 / "brpa_envelope.json")["card"]
    source = load(NATIVE01, "_one_seat_original_BRPA_01")
    audit = source.Audit(out)
    audit.checks = []

    def callback(caseid, symbol, card, original, public, archive, market, session, score_id):
        return dict(case_id=caseid, symbol=symbol, card=card, source=original, public_evidence=public,
                    later_archive_clock=archive, market_observation=market, opening_session=session, score_id=score_id)

    observed = audit.brpa(callback)
    require_equal = (observed["card"] == incumbent and observed["case_id"] == CASE and observed["score_id"] == SID
                     and observed["card"]["decision_at"] == DECISION and observed["card"]["execution_eligible"] is False
                     and observed["card"]["decision"] == "research_observation_only"
                     and observed["card"]["order_target"] is None)
    need(require_equal, "ORIGINAL_BRPA_RESEARCH_VERSION_CHANGED")
    envelope = out / "BRPA_ORIGINAL_RESEARCH_ENVELOPE.json"
    envelope.write_text(json.dumps({"card": observed["card"]}, ensure_ascii=False, indent=2) + "\n")
    return envelope, observed | {"native_replay_entry": pin(NATIVE01), "same_canonical_card": pin(ARCHIVE01 / "brpa_envelope.json"),
                                 "generated_card_ref": pin(envelope), "outcome_check": audit.checks,
                                 "actual_original_01_receipt_at_decision": None}


def frozen_02():
    contract, refs, sessions, batches, schedule = selection.load_source()
    key = ("AssetGrowth", "202104")
    entry = batches[key]
    original = read(BASE_TARGET)
    decision = selection.instant(DECISION)
    start = next(row for row in sessions if row[0] == "2021-05-03")
    ids = pq.read_table(contract["inputs"]["eligibility"]["path"], columns=["security_id"],
                        filters=[("score_month", "==", 202104), ("eligible", "==", True)], use_threads=False)["security_id"].to_pylist()
    need(len(ids) == len(set(ids)) and schedule[key] == decision and start[1] == selection.instant(OPEN), "PRIVATE_EXACT_FROZEN_DECISION")
    meta = json.loads(selection.checked_bytes(entry["metadata"]))
    scores = selection.receive_scores(entry, meta, selection.checked_bytes(meta["files"]["scores.csv"]), set(ids), decision)
    policy = read(selection.POLICY)
    rebuilt = selection.build_target(meta, scores, start, policy, original["target"]["bindings"])
    seat = next(row for row in rebuilt["target"]["positions"] if row["security_id"] == SID)
    need(rebuilt == original and rebuilt["target"]["scope"] == "historical_research_only"
         and seat["rank"] == 8 and seat["target_weight"] == "0.1" and policy["order_authorization"] is False
         and rebuilt["target"]["execution_binding"]["status"] == "REQUIRES_REAL_HISTORICAL_EXECUTION_CONTEXT",
         "ORIGINAL_NATIVE_TARGET_REPLAY_DRIFT")
    return rebuilt, {"native_02_code": pin(Path(selection.__file__)), "matching_frozen_target": pin(BASE_TARGET),
                     "target_id": rebuilt["target_id"], "scope": rebuilt["target"]["scope"],
                     "score_metadata": entry["metadata"], "score_source": meta["files"]["scores.csv"],
                     "snapshot_eligibility": contract["inputs"]["eligibility"], "calendar": refs["calendar"],
                     "valid_scores": len(scores), "exact_historical_decision": DECISION,
                     "modeled_execution_open": OPEN, "seat": seat, "content_equal": True,
                     "actual_02_judgment_receipt_at_decision": None, "research_scope_order_authorized": False}


def main(out):
    rows = original_rows()
    target, archived = frozen_02()
    history05 = original_05(out, target)
    envelope, card = primary_01(out)
    strict = result([sys.executable, "-B", NATIVE02, "--judgment-card", envelope,
                     "--admission-id", "brpa-no-live-or-retroactive-approval"], ROOT, 2, "ANNOTATION_OR_UNQUALIFIED_CARD")
    control = LANES.parent / "V1.2_P2固定样例联验/one_command_run_001/02_target.json"
    argv = [sys.executable, "-B", str(TARGET02), "--card", str(envelope), "--manifest-sha256",
            read(control)["target"]["manifest_sha256"]]
    legacy = subprocess.run(argv, cwd=ROOT, capture_output=True, text=True, check=False, timeout=20)
    need(legacy.returncode == 1 and not legacy.stdout and "UNSUPPORTED_CARD_SCOPE" in legacy.stderr,
         "LEGACY_02_MUST_REJECT_BOUNDED_RESEARCH_CARD")
    feedback = out / "02_research_state"
    feedback.mkdir()
    record = result([sys.executable, "-B", "-m", "domains.historical_performance.feedback", "--state-dir", feedback,
                     "receive-research", "--case-id", CASE, "--card-id", card["card"]["card_id"],
                     "--target-id", target["target_id"]], OS, 2, "RESEARCH_CASE_UNKNOWN")
    return {"status": "SAME_05_01_02_BRPA_RESEARCH_JOIN_ORIGINAL_STRICT_REFUSAL", "scope": SID, "decision_cutoff": DECISION,
            "source_market_context": rows, "native_05": history05, "original_01": card,
            "original_02_factor_target": archived, "native_02_strict_refusal": strict, "native_02_research_receipt_refusal": record,
            "legacy_02_P1_refusal": {"argv": argv, "exit": legacy.returncode, "reason": "UNSUPPORTED_CARD_SCOPE"},
            "new_executable_decisions": 0, "new_01_driven_targets": 0, "orders": 0, "network_requests": 0,
            "exact_missing": ["actual in-window project receipt of a valid, licensed BRPA common CUSIP 089482103 best offer and display size",
                "original effective 01 approval, strategy cap, qualified evidence and received matching card revision",
                "authorized historical account, strategy eligibility and native same-clock 02 acceptance"],
            "replay_uses_a_later_daily_open_and_daily_volume_only_as_research_context": True}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output")
    args = parser.parse_args()
    out = HERE / args.output
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and args.output.startswith("run_")
         and out.parent == HERE and out.resolve() == out, "PRIVATE_RESULT_DIRECTORY_REQUIRED")
    out.mkdir()

    def guard(event, params):
        if event.startswith("socket."):
            raise PermissionError("NO_EXTERNAL_SOURCE_CALLS")
        if event != "open" or isinstance(params[0], int):
            return
        path = Path(os.fsdecode(params[0])).resolve()
        if (params[2] or 0) & (os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND | os.O_CREAT):
            need(path.is_relative_to(out) or path == Path(os.devnull), "WRITES_ONLY_IN_OWN_OUTPUT")

    sys.addaudithook(guard)
    data = main(out)
    target = out / "RESULT.json"
    with target.open("x") as file:
        json.dump(data, file, ensure_ascii=False, indent=2, allow_nan=False)
        file.write("\n")
    print(json.dumps(pin(target), ensure_ascii=False))
