"""Replay one canonical close and the same native 05 path in synthetic control stores."""

import argparse
from datetime import date, timedelta
import json
import os
from pathlib import Path
import re
import subprocess
import sys

# The reproduction command uses isolated Python mode.
sys.path.insert(0, str(Path(__file__).resolve().parent))
import ingest


HERE = ingest.HERE
NATIVE = ingest.prepare
CLOSE = ingest.close05
RETRY = ingest.PORTAL / "dec08_licensed_close_retry_candidate"
OLD_BATCH = "sharadar-20261208-224500-dec08-observation"
REAL_SCOPE_SHA = "534ee481c5db15985e0fb5aebd55c36baceda45547e4a5bbbab3ba28eabed94a"
REAL_RECEIPT_SHA = "ec20e83013c2992c2248973fc155d986f06dee1710def06c03f5918691536020"
MARKET_DAY = date.fromisoformat("2026-12-08")


def run(args, **kwargs):
    completed = subprocess.run(args, check=False, capture_output=True, text=True, timeout=65, **kwargs)
    if completed.stderr:
        raise RuntimeError(completed.stderr)
    return completed.returncode, json.loads(completed.stdout)


def intake_args(day, attempt, scope, scope_sha, receipt_sha):
    return ["--session", str(day), "--attempt", str(attempt), "--scope", str(scope),
            "--scope-sha256", scope_sha, "--receipt-sha256", receipt_sha]


def intake(operation, args):
    return run([sys.executable, "-I", "-B", str(HERE / "ingest.py"), operation, *args])


def native_db(module, op, state, batch, cutoff, *, control=False):
    args = ["--control"] if control else []
    return run([sys.executable, "-B", str(module), op, "--batch-id", batch, "--state", str(state),
                "--as-of", cutoff, *args],
               env=os.environ | {"PYTHONPATH": str(NATIVE.ENGINE)}, cwd=NATIVE.ENGINE)


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def fixture(root, day, change=None):
    root.mkdir(mode=0o700)
    attempt = root / "attempt"
    attempt.mkdir(mode=0o700)
    plan = ingest.preflight.plan(day)
    close = ingest.stamp(plan["official_close_utc"])
    window = close + timedelta(minutes=30)
    deadline = close + timedelta(hours=2)
    schedule = {"session": str(day), "official_close_at": close.isoformat(), "not_before": window.isoformat(),
                "deadline": deadline.isoformat(), "calendar_version": plan["calendar_version"],
                "next_http_requests_max": 1}
    scope = {"status": CLOSE.CONTROL, "controller_chat": CLOSE.CONTROL, "at": close.isoformat(), "date": str(day),
             "symbols": list(ingest.native.SYMBOLS), "declared_use": "licensed_existing_valuation_only",
             "approved_request_count": 1, "additional_fee_authorized": False,
             "production_registration_authorized_by_this_wrapper": False,
             "schedule": schedule | {"attempt": str(attempt)}}
    start = schedule | {"license": plan["entitlement_reference"], "pid": os.getpid(),
                        "http_requests_started": 0, "observed_at": close.isoformat()}
    claim = {"source": "CLAIMED_BEFORE_ORIGINAL_HTTP_CALL", "request_limit": 1, "at": window.isoformat()}
    payload = f"ticker,date,close,closeunadj,volume,lastupdated\nMSFT,{day},13,13,20,{day}\nWMT,{day},17,17,30,{day}\n"
    receipt = {"mode": CLOSE.CONTROL, "receipt_kind": CLOSE.CONTROL, "status": "RECEIVED_FULL_PROBE",
               "provider": "Sharadar", "http_status": 200, "http_requests": 1,
               "request_started_at": window.isoformat(), "response_received_at": (window + timedelta(seconds=1)).isoformat(),
               "entitlement_reference": plan["entitlement_reference"]["path"],
               "endpoint_without_parameters": plan["endpoint_without_parameters"],
               "parameters_without_credential": {"ticker": "MSFT,WMT", "from": str(day), "to": str(day),
                                                  "fields": ",".join(CLOSE.FIELDS), "limit": "2", "format": "csv",
                                                  "sort": "date.asc"},
               "close_observation_basis": "provider_daily_EOD_stock_SPLIT_adjusted_close",
               "provider_first_published_at": None, "authorized_current_portfolio_run_registered": False,
               "operational_close_report_registered": False, "expected_rows": 2, "rows_received": 2,
               "present_instruments_with_dates": plan["expected_ticker_rows"], "missing_instruments_with_dates": [],
               "last_updated_values": [str(day)]}
    if change == "late":
        receipt["response_received_at"] = deadline.isoformat()
    if change == "old-rows":
        payload = payload.replace(str(day), str(day - timedelta(days=1)))
    if change == "unpermitted":
        scope["status"] = "PENDING"
    if change == "duplicate":
        header, first, _ = payload.splitlines()
        payload = "\n".join([header, first, first]) + "\n"
    if change == "one-row":
        payload = "\n".join(payload.splitlines()[:2]) + "\n"
    if change != "missing-claim":
        write_json(attempt / "REQUEST_CLAIM.json", claim)
    raw_path = attempt / "licensed_prices_private.csv"
    raw_path.write_text(payload)
    raw_ref = NATIVE.reference(raw_path)
    receipt |= {"response_sha256": raw_ref["sha256"], "response_byte_count": raw_ref["bytes"]}
    if change == "wrong-payload":
        raw_path.write_text(payload + "\n")
    receipt_file, scope_file = attempt / "RECEIPT.json", root / "SCOPE.json"
    write_json(attempt / "START.json", start)
    write_json(receipt_file, receipt)
    write_json(scope_file, scope)
    return intake_args(day, attempt, scope_file, NATIVE.reference(scope_file)["sha256"],
                       NATIVE.reference(receipt_file)["sha256"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("label")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", args.label):
        parser.error("Use a new lowercase alphanumeric or hyphenated label")
    label = args.label
    out = HERE / f"verification-{label}"
    out.mkdir(mode=0o700)
    canonical = NATIVE.ENGINE / "local/data_support"
    tracked = [CLOSE.AUTHORITY, NATIVE.MODULE, canonical / "quote_batches.sqlite3"]
    before = [NATIVE.reference(path) for path in tracked]

    scope = RETRY / "controller-run-002/AUTHORIZED_SCOPE_READBACK.json"
    actual_args = intake_args(MARKET_DAY, RETRY / "attempt-002", scope, REAL_SCOPE_SHA, REAL_RECEIPT_SHA)
    rc, exact = intake("compare-existing", [*actual_args, "--batch-id", OLD_BATCH])
    assert rc == 0 and exact["status"] == "EXISTING_ORIGINAL_05_BATCH_MATCHED"
    registration = json.loads((RETRY / "register-audit-002/RESULT.json").read_text())
    first_visibility = registration["registered_at"]
    just_before = (ingest.stamp(first_visibility) - timedelta(microseconds=1)).isoformat()
    hidden = native_db(NATIVE.MODULE, "read-batch", canonical, OLD_BATCH, just_before)
    rc, registered = native_db(NATIVE.MODULE, "read-batch", canonical, OLD_BATCH, first_visibility)
    assert hidden == (2, {"status": "rejected", "reason": "CLOSE_BATCH_NOT_VISIBLE"})
    assert rc == 0 and registered["proof"] == exact["native_inspect"] and len(registered["revisions"]) == 2
    write_json(out / "CANONICAL_READBACK.json", {"compare": exact, "before": hidden[1],
                                               "registered_at": first_visibility, "after": registered})

    checked = {}

    def rejected(case, call, expected, code=2):
        run_name = f"run-{label}-{case}"
        rc, result = intake("prepare", [*call, "--run", run_name])
        assert rc == code and result["reason"] == expected, (case, rc, result)
        assert not (HERE / run_name).exists()
        checked[case] = result

    rejected("old-canonical", actual_args, "INTAKE_OLD_OR_ALREADY_CATALOGED_SESSION")
    rejected("old-input-for-new-day", [actual_args[0], "2026-12-09", *actual_args[2:]], "INTAKE_SCOPE_SESSION_MISMATCH")
    for name, reason in [
        ("late", "INTAKE_ORIGINAL_RECEIPT_OUTSIDE_WINDOW"),
        ("old-rows", "CLOSE_BATCH_RESPONSE_COVERAGE_MISMATCH"),
        ("unpermitted", "INTAKE_EXACT_CONTROLLER_SCOPE_REQUIRED"),
        ("duplicate", "CLOSE_BATCH_RESPONSE_COVERAGE_MISMATCH"),
        ("one-row", "INTAKE_ORIGINAL_RECEIPT_COVERAGE_MISMATCH"),
        ("missing-claim", "INTAKE_ORIGINAL_PROJECT_FILE_REQUIRED"),
        ("wrong-payload", "INTAKE_ORIGINAL_RESPONSE_HASH_OR_SIZE_MISMATCH"),
    ]:
        rejected(name, [*fixture(out / name, MARKET_DAY, name), "--control"], reason)
    good = fixture(out / "synthetic", MARKET_DAY)
    wrong_scope_hash = [*good]
    wrong_scope_hash[wrong_scope_hash.index("--scope-sha256") + 1] = "0" * 64
    rejected("wrong-scope-hash", [*wrong_scope_hash, "--control"], "INTAKE_CONTROLLER_SCOPE_HASH_MISMATCH")
    rejected("wrong-receipt-hash", [*good[:-1], "0" * 64, "--control"], "INTAKE_ORIGINAL_RECEIPT_HASH_MISMATCH")
    rejected("control-in-actual", good, "INTAKE_ISOLATED_INPUT_FORBIDDEN")
    other_day = date.fromisoformat("2026-12-07")
    control_cases = {}
    for day, inputs in [(MARKET_DAY, good), (other_day, fixture(out / "synthetic-second-date", other_day))]:
        name = f"run-{label}-control-{day:%Y%m%d}"
        rc, res = intake("prepare", [*inputs, "--control", "--run", name])
        assert rc == 0 and res["status"] == "ISOLATED_CONTROL_ONLY" and res["session"] == str(day)
        proposal = json.loads(Path(res["original_05_proposal_result"]["path"]).read_text())
        proof = proposal["proposed_proof"]
        module = Path(proposal["proposal"]["module"]["path"])
        assert proof["scope"] == CLOSE.CONTROL and {row["session_date"] for row in proof["rows"]} == {str(day)}
        assert len(proposal["existing_proofs_unchanged"]) == len(CLOSE.authority()["batches"])
        normal_rc, denial = NATIVE.inspect(module, res["batch_id"], res["as_of"])
        assert normal_rc == 2 and denial["reason"] == "CLOSE_BATCH_SYNTHETIC_NOT_ALLOWED"
        state = out / f"state-{day:%Y%m%d}"
        state.mkdir(mode=0o700)
        reg_code, reg = native_db(module, "register", state, res["batch_id"], res["as_of"], control=True)
        assert reg_code == 0 and reg["proof"] == proof and reg["append_seq"] == 1 and len(reg["revisions"]) == 2
        first = reg["registered_at"]
        assert native_db(module, "read-batch", state, res["batch_id"], first, control=True) == (0, reg)
        assert native_db(module, "register", state, res["batch_id"], first, control=True) == (0, reg)
        assert sorted(path.name for path in state.iterdir()) == ["quote_batches_control.sqlite3"]
        control_cases[str(day)] = {"prepare": res, "control_register_exit": reg_code,
                                   "production_inspect": denial, "append_seq_after_repeat": reg["append_seq"]}

    future = date.fromisoformat("2026-12-09")
    now = ingest.native.utc()
    future_scope = ingest.preflight.plan(future)
    if now < ingest.stamp(future_scope["official_close_utc"]):
        rejected("pre-close", [*fixture(out / "future-control", future), "--control"], "INTAKE_SESSION_NOT_CLOSED", 75)
    for day in ("2026-12-11", "2026-12-14"):
        assert ingest.preflight.plan(date.fromisoformat(day))["session"] == day

    assert before == [NATIVE.reference(path) for path in tracked]
    result = {"status": "CONTROL_REPLAY_AND_CANONICAL_READBACK_VERIFIED",
              "canonical_readback": NATIVE.reference(out / "CANONICAL_READBACK.json"), "controls": control_cases,
              "rejections": checked, "next_session": future_scope, "as_of": now.isoformat(),
              "formal_artifacts_unchanged": before, "formal_writes": 0, "external_requests": 0}
    write_json(out / "RESULT.json", result)
    print(json.dumps(NATIVE.reference(out / "RESULT.json"), ensure_ascii=False))


if __name__ == "__main__":
    main()
