"""Read the original SPY expiry and replay only into temporary local databases."""
import importlib.util
import json
from argparse import ArgumentParser
from decimal import Decimal
from hashlib import file_digest
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
LANES = HERE.parents[1].relative_to(ROOT)
W13 = LANES / "assets/wave13"
SEALED = W13 / "moderator_recheck_1432"
PORTAL = Path("05_数据与运行支撑/Investment_OS_2.0")
DATA = Path("因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01")
SERIES = "OSI:SPY   230915C00440000"
ORIGIN = "e82027df5212f8e0849a71b74ce3a0a92ced923bfa70e9ed5f46f2b3174750f8"
T2 = "2023-09-19"
PINS = {
    W13 / "verify_spy_physical.py": "85e62c7dac58d3c03ed42ed6ec01721faec11d71de31cc74257c23b17d282725",
    SEALED / "verification.json": "05b657e59592a9e21b14456eaf9e20188055383c59051d2a1e43adddbaee2805",
    SEALED / "contract_and_source.json": "a9ff987346475e4e1d29f8b0b31e39e2187e2ec9a2568a9667dc4cbb267846d8",
    LANES / "research/wave4/option_replay.py": "51bba1b7e04528ab773f6b3e5b5a952f1de5ced5ba2cce95cde187bd47a42559",
    LANES / "research/wave4/build_inputs.py": "add05c3d8c1e3cc5ac90e6f42c7dd42ecaa84d7a75e2c3c7d34334e99d5a3264",
    LANES / "research/wave3/run/option_quote_intake.json": "803a230a387754e4d48cffb7cb7d8cd339d5e99c9483a97ec98f9c23e074c38f",
    LANES / "research/wave30/handoff_requirements.json": "d8ed56521df972ea8e6145cd173be33c34f404095126e7d9a0f700918a323c2d",
    LANES / "research/wave30/moderator_independent/verification.json": "1caba0353d827c153309bed311c636650941c654dabfa0a404e5c93f9ec40c4c",
    LANES / "execution/wave7/physical_expiry.py": "272c980bb7702b7e0f6180f2a3de1b6d5a05a6041f30a2b733735bb383fd7232",
    LANES / "execution/wave7/moderator_recheck/final_states.json": "97c3cf3ba2b390fc493be43863d46fcb47d36e476ce0d2a003620acebefe9c5f",
    LANES / "assets/wave14/moderator_canonical_1539/actual_04_report.json": "7cc965e2cdb037ee31659f085f0eb91c4915e21b677d737f74e095e96c0232aa",
    PORTAL / "domains/historical_performance/asset_research.py": "fa73f79718f7b5e6ad82916fcc419831d3c637502d239ab8e1e1bb3c9e58c900",
    PORTAL / "domains/historical_performance/asset_research_sources.json": "54efce6da775f0d890b16c7116eb865ba154a47d45c1553466d3d4f09e8f1ff4",
    PORTAL / "domains/historical_performance/admitted.py": "5eaf7757c8796705e4234787f5f167a7e005d1936202759ec55ca96174a3143b",
    PORTAL / "domains/user_config/replay.py": "fcc10471e60d4aa39df2c3d643875cc5ecdf8868b31c06f67192282bde79dffe",
    DATA / "clean/tickers.parquet": "8c8d546b8f727d494645dc7694028a1c3144dc7f049f9505ca380427b3e1e9b4",
    DATA / "DATA_HANDOFF.md": "201f8f2d66ed27136c36164956d77f1eeb6a61750f63a34a5e984d982a180d89",
}
MISSING = "ACCOUNT_PRIMARY_EVIDENCE_MISSING"
PREVIEW = "domains.historical_performance.asset_research"


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


def original_helper():
    spec = importlib.util.spec_from_file_location("wave13", ROOT / W13 / "verify_spy_physical.py")
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    return helper


def native(helper):
    commands = []
    prior = read(ROOT / SEALED / "verification.json")
    with TemporaryDirectory(dir=HERE, prefix="private-replay-") as name:
        private = Path(name)
        mirror, mirror_sources = helper.mirror(private)

        def run(probe, argv, expected, cwd=ROOT):
            args = list(map(str, argv))
            proc = subprocess.run([sys.executable, "-B", *args], cwd=cwd, capture_output=True,
                                  text=True, timeout=50, check=False)
            require(proc.returncode == (2 if expected else 0), (probe, proc.stdout, proc.stderr))
            body = json.loads(proc.stdout)
            if expected:
                require(body.get("reason") == expected, (probe, body))
            relative_args = [part.replace(str(private), "<private>").replace(str(ROOT), "<project>")
                             for part in args]
            commands.append({"probe": probe, "argv_after_python_B": relative_args, "exit": proc.returncode,
                             "result": body.get("reason", body.get("status", "READ_OK"))})
            return body

        wave4 = mirror / helper.R4
        db = wave4 / "isolated_spy.sqlite3"
        shutil.copyfile(mirror / helper.ACCEPTED / "option_research.sqlite3", db)
        replay = (wave4 / "option_replay.py", db, "spy")
        book = run("03_original_expiry_read", (*replay, "snapshot"), None)
        require(book == helper.read(helper.checked(helper.ACCEPTED / "spy_pending_after_reopen.json")),
                "original bounded 03 account drift")
        end = book["events"][-1]
        require(end["ledger_id"] == prior["03_expiry_ledger_id"] == ORIGIN and end["event_seq"] == 3,
                "native terminal identity mismatch")
        initial = digest(db)
        run("03_original_no_cash_post", (*replay, "append", "cash_delivery", T2),
            "PHYSICAL_SETTLEMENT_CANNOT_POST_CASH")
        require(digest(db) == initial, "rejected research write changed private book")

        wave7 = mirror / helper.PHYS
        physical_db = wave7 / "private_physical.sqlite3"
        physical = (wave7 / "physical_expiry.py", "--db", physical_db, "historical-reference")
        base = run("03_physical_bind", (*physical, "init"), None)["event"]
        run("03_risk_check", (*physical, "advance", "--event", ROOT / SEALED / "risk_check_request.json"), None)
        inquiry = run("03_T2_local_delivery_inquiry", (*physical, "advance", "--event",
                       ROOT / SEALED / "delivery_inquiry_request.json"), None)["event"]
        require(inquiry["detail"]["broker_lookup_observed"] is False, "local inquiry portrayal changed")
        required_proofs = {"exercise_confirmed": MISSING, "do_not_exercise": MISSING, "funding_confirmed": MISSING,
                           "deliver_shares": MISSING, "assignment_confirmed": "LONG_CALL_CANNOT_ACCEPT_SHORT_ASSIGNMENT",
                           "cash_delivery": "PHYSICAL_SETTLEMENT_CANNOT_POST_INTRINSIC_CASH"}
        for event, reason in required_proofs.items():
            if event == "funding_confirmed":
                request = private / "funding_request.json"
                write(request, {"event_id": "audit-funding", "kind": event,
                                "at": "2023-09-19T13:31:00Z", "proof_id": "negative-input-without-actual-proof"})
            else:
                request = ROOT / SEALED / (event + "_request.json")
            initial = digest(physical_db)
            run("03_physical_" + event, (*physical, "advance", "--event", request), reason)
            require(digest(physical_db) == initial, (event, "rejection changed book"))
        last = run("03_physical_reopen", (*physical, "history"), None)
        require(last["latest"]["state"] == base["state"] == prior["physical_state_after_conditional_t2"]
                and len(last["events"]) == 3, "historical unresolved proof drift")

        state = private / "isolated_04"
        state.mkdir()
        policy = ROOT / helper.POLICY
        expected_policy = digest(policy)
        policy_copy = state / "policies.sqlite3"
        shutil.copyfile(policy, policy_copy)
        packet = ROOT / SEALED / "contract_and_source.json"
        run("03_formal_packet", ("-m", "domains.user_config.replay", "--policy-db", policy_copy, "start",
            "--policy-scope", "value", "--packet", packet, "--packet-sha256", digest(packet)),
            "HISTORICAL_PACKET_NOT_APPROVED", ROOT / PORTAL)
        preview = ("-m", PREVIEW, "--state-dir", state)
        run("04_pending_preview", (*preview, "publish-preview", "--case", "spy-physical"),
            "PHYSICAL_EXPIRY_UNRESOLVED", ROOT / PORTAL)
        for label, cut in (("expiry_close", "2023-09-15T20:00:00Z"), ("after_T2_close", "2023-09-19T20:00:00Z")):
            run("04_preview_read_" + label, (*preview, "read", "--case", "spy-physical", "--decision-at", cut),
                "ASSET_RESEARCH_PREVIEW_UNKNOWN", ROOT / PORTAL)
        run("04_formal_publish", ("-m", "domains.historical_performance.admitted", "--state-dir", state, "publish",
            "--source-run-id", ORIGIN, "--event-upper-seq", "3", "--experiment-id", "spy-physical",
            "--policy-scope", "value"), "ADMITTED_RUN_UNKNOWN", ROOT / PORTAL)
        require([path.name for path in state.iterdir()] == ["policies.sqlite3"]
                and digest(policy_copy) == digest(policy) == expected_policy, "native formal state mutated")
        require(all(digest(ROOT / rel) == sha for rel, sha in mirror_sources.items()), "source drift during replay")

    return {"probes": commands, "original_source_mirror_sha256": mirror_sources,
            "formal_policy_source_sha256": expected_policy, "formal_admissions_added": 0,
            "formal_reports_added": 0, "03_lifecycle": [record["kind"] for record in book["events"]],
            "03_expiry_seq": end["event_seq"], "03_expiry_ledger_id": ORIGIN,
            "03_actual_account_native_evidence": end["native_evidence"],
            "03_T2_local_inquiry": inquiry["detail"], "physical": last["latest"]["state"],
            "04_terminal_nav_usd": None}


def observed(helper):
    evidence = helper.extract()
    original_packet = read(ROOT / SEALED / "contract_and_source.json")
    require(evidence == original_packet and evidence["instrument"]["input_contract"] == SERIES,
            "historical archive matched a different contract")
    intake = read(ROOT / LANES / "research/wave3/run/option_quote_intake.json")
    intake_gaps = {key: intake[key] for key in (
        "expiry_option_quote", "actual_option_orders", "actual_option_fills", "option_position_at_expiry",
        "exercise_or_contrary_instruction", "actual_exercise_or_assignment", "actual_clearance_and_settlement")}
    require(intake["source_scope"] == "public_specimen_local_evaluation_only"
            and intake["expiry_settlement_established"] is False and intake["execution_eligible"] is False
            and all(value is None for value in intake_gaps.values()), "intake scope changed")
    funds = read(ROOT / LANES / "research/wave30/moderator_independent/verification.json")["etf"]
    tickers = pq.read_table(ROOT / DATA / "clean/tickers.parquet", filters=[("ticker", "=", "SPY")],
                            columns=["ticker", "permaticker", "cusips", "exchange", "category"]).to_pylist()
    identity, = tickers
    require(identity["permaticker"] == "118691" and identity["cusips"] == "78462F103"
            and funds["instrument_id"] == "SHARADAR:" + identity["permaticker"]
            and funds["normalized_funds_sha256"] == evidence["expiry_observations"]["source"]["sha256"],
            "licensed identity or bar archive mismatch")
    old_states = read(ROOT / LANES / "execution/wave7/moderator_recheck/final_states.json")
    synthetic = old_states["synthetic-exercise"]["state"]
    same_day = read(ROOT / LANES / "assets/wave14/moderator_canonical_1539/actual_04_report.json")
    require(synthetic["shares"] == 100 and same_day["report"]["closing_nav"] == "9955.00",
            "alternate case evidence mismatch")
    shares = evidence["instrument"]["standard_shares_per_contract"]
    strike = Decimal(evidence["instrument"]["strike"])
    underlier_close = Decimal(evidence["expiry_observations"]["vendor_close"]["closeunadj"])
    option = evidence["option_observation"]
    return {"instrument": evidence["instrument"], "underlying_licensed_identity": identity,
            "option_market_quote": {"observation": option["quote"], "source": option["source"],
                                   "matched_archive_members": [item["member"] for item in option["two_exact_rows"]],
                                   "same_archive": True, "original_historical_project_intake": None},
            "licensed_underlying_regular_close": evidence["expiry_observations"],
            "licensed_underlying_archive_project_receipt_utc": funds["source_archive_received_at"],
            "original_quote_intake_gaps": intake_gaps,
            "rule_scenario_only": {"simulated_contracts": 1, "standard_shares_if_exercised": shares,
                                   "cash_debit_usd_if_exercised": str(strike * shares),
                                   "conditional_T2_date": T2,
                                   "reference_intrinsic_usd": str((underlier_close - strike) * shares),
                                   "observed_cash_or_delivery": None},
            "excluded_alternative_cases": {
                "2023-08-25_same_day_research_close": {key: same_day["report"][key] for key in
                                                     ("scope", "report_id", "closing_nav")},
                "synthetic_parent": {key: synthetic[key]
                                     for key in ("status", "shares", "cash_cents")}}}


def main(mode):
    for path, sha in PINS.items():
        require(digest(ROOT / path) == sha, (path, "pinned source changed"))
    helper = original_helper()
    public = HERE / "PUBLIC_READBACK.json"
    result = {"status": "ORIGINAL_REJECTIONS_REPRODUCED_ACTUAL_ACCOUNT_DELIVERY_UNRESOLVED",
              "source_pins": {str(path): sha for path, sha in PINS.items()},
              "public_readback_sha256": digest(public), "local_evidence": observed(helper),
              "native_replay": native(helper),
              "formal_missing": read(public)["formal_missing"],
              "actual_account_outcome": None, "actual_share_credit": None, "actual_strike_cash_debit": None}
    require(all(item is None for item in result["native_replay"]["03_actual_account_native_evidence"].values()),
            "native account proof added")
    out = HERE / "RESULT.json"
    if mode == "stage":
        write(out, result)
    require(read(out) == result, "replay differs from sealed evidence")
    print(result["status"], len(result["native_replay"]["probes"]), digest(out))


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("stage", "verify"))
    main(parser.parse_args().mode)
