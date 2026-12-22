"""Exercise original and candidate 02 programs and independently re-read approved SPY sources."""
from datetime import datetime, timedelta, timezone
from fractions import Fraction
from hashlib import file_digest, sha256
import json
from pathlib import Path
import shutil
import subprocess
import sys

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
STOCK = LANES / "selection"
ASSETS = LANES / "assets"
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
CANDIDATE = HERE / "candidate"
REGISTRY = CANDIDATE / "etf_control.json"
ORIGINAL_STATE = ASSETS / "wave7/moderator_joint/state/feedback_receipts.sqlite3"
POLICY_STATE = (LANES.parent / "V1.2中控联调"
                / "portal_canonical_acceptance/admitted_history_readback_v2/state/policies.sqlite3")


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def mirror(root, candidate, registry):
    selection = root / STOCK.relative_to(PROJECT)
    selection.mkdir(parents=True)
    area = root / "因子研究与量化选股"
    if not candidate:
        area.symlink_to(PROJECT / area.name, target_is_directory=True)
    else:
        area.mkdir()
        for name in ("中控", "研究推进_2026-12-01"):
            (area / name).symlink_to(PROJECT / area.name / name, target_is_directory=True)
    shutil.copyfile(STOCK / "policy.json", selection / "policy.json")
    shutil.copyfile((CANDIDATE if candidate else STOCK) / "selection.py", selection / "selection.py")
    if candidate:
        # Local research refs in this mirror need real files under the trusted root.
        for name in ("etf_intake.py", "etf_control.json"):
            shutil.copyfile(CANDIDATE / name, selection / name)
        for ref in registry["refs"].values():
            target = root / ref["path"]
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(PROJECT / ref["path"], target)
    return selection


def independent_source_readback(registry):
    from verify_spy_20230822 import raw_spy_rows

    refs = registry["refs"]
    recent = read(PROJECT / refs["research_score"]["path"])
    receipt = read(PROJECT / refs["source_receipt"]["path"])
    past = read(PROJECT / refs["historical_2023_probe"]["path"])
    approved = read(PROJECT / refs["approval_scope"]["path"])
    anchors = (recent["input_dates"], [x["date"] for x in past["score"]["source_rows"]])
    raw_funds = receipt["evidence"]["known_vendor_receipts"]["funds"]
    raw_tickers = receipt["evidence"]["known_vendor_receipts"]["tickers"]
    frame = Path(approved["input_bindings"]["normalized_quotes"]["path"])
    identifiers = Path(approved["input_bindings"]["normalized_identity"]["path"])
    inputs = [(PROJECT / raw_funds["path"], raw_funds["sha256"]),
              (PROJECT / raw_tickers["path"], raw_tickers["sha256"]),
              (frame, approved["input_bindings"]["normalized_quotes"]["sha256"]),
              (identifiers, approved["input_bindings"]["normalized_identity"]["sha256"])]
    for path, expected in inputs:
        assert sha(path) == expected
    dates = set(anchors[0] + anchors[1] + ["2026-11-02", "2023-08-22"])
    before = raw_spy_rows(PROJECT / raw_funds["path"], dates)
    after = pq.read_table(frame, filters=[("ticker", "=", "SPY"), ("date", "in", sorted(dates))]).to_pylist()
    by_date = {r["date"]: r for r in after}
    assert {r["date"]: r for r in before} == by_date and len(before) == len(after) == len(dates)
    fractions = [Fraction(by_date[seq[-1]]["closeadj"]) / Fraction(by_date[seq[0]]["closeadj"]) - 1 for seq in anchors]
    assert fractions == [Fraction(*recent["exact_fraction"]), Fraction(*past["score"]["exact_fraction"])]
    id_row, = pq.read_table(identifiers, filters=[("permaticker", "=", "118691"),
                                                  ("table", "=", "funds")]).to_pylist()
    assert (id_row["ticker"], id_row["category"], id_row["exchange"], id_row["currency"], id_row["cusips"],
            id_row["figi"]) == ("SPY", "ETF", "NYSEARCA", "USD", "78462F103", "BBG000BDTBL9")
    today = by_date["2026-11-02"]
    historical_bar = by_date["2023-08-22"]
    cross = past["market"]["post_cutoff_opening_cross"]
    assert today["open"] == "759.45" and historical_bar["open"] == "441.18"
    assert historical_bar["closeadj"] != historical_bar["closeunadj"] == "438.15"
    assert Fraction(cross["price_usd"]) == Fraction("441.16") and cross["matched_shares"] == 172
    assert cross["exchange_event_utc"] > past["historical_decision_probe_at"]
    assert past["market"]["authorized_route"] is None and past["market"]["applicable_own_quantity"] is None
    return {
        "input_sha256":{str(path):expected for path,expected in inputs}, "matched_raw_normalized_rows":len(dates),
        "score_exact_fractions":list(map(str,fractions)), "2026_reference_open_usd":today["open"],
        "2023_reference_open_usd":historical_bar["open"], "2023_vendor_unadjusted_close_usd":historical_bar["closeunadj"],
        "2023_vendor_total_return_close_usd":historical_bar["closeadj"],
        "2023_actual_exchange_cross_usd":cross["price_usd"], "cross_happened_after_decision":True,
        "authorized_quantity":None, "historical_first_project_intake":None,
    }


def verify(output):
    registry = read(REGISTRY)
    sources = {PROJECT / r["path"]: r["sha256"] for r in registry["refs"].values()}
    sources.update({p:sha(p) for p in (STOCK / "selection.py", STOCK / "policy.json", ORIGINAL_STATE, POLICY_STATE,
                    PORTAL / "domains/historical_performance/feedback.py",
                    PORTAL / "domains/historical_performance/etf_observation.py",
                    ASSETS / "wave12/verify_spy_20230822.py")})
    original = mirror(output / "baseline", False, registry)
    candidate = mirror(output / "candidate", True, registry)
    state = output / "state"
    state.mkdir()
    for path in (ORIGINAL_STATE, POLICY_STATE):
        shutil.copyfile(path, state / path.name)
    commands = []

    def run(label, *arguments, code=0, reason=None, cwd=PROJECT, decode=True):
        argv = [sys.executable, "-B", *map(str, arguments)]
        proc = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, timeout=90)
        assert proc.returncode == code, (label, proc.returncode, proc.stdout, proc.stderr)
        result = json.loads(proc.stdout) if decode else proc.stdout
        if reason is not None:
            assert (result.get("reason") if decode else proc.stderr.strip().splitlines()[-1]) == reason, result
        commands.append({"label":label,"argv":argv,"cwd":str(cwd),"exit_code":proc.returncode,
                         "result":result,"stderr":proc.stderr})
        return result

    legacy = read(PROJECT / registry["refs"]["original_02_receipt"]["path"])
    before_legacy = datetime.fromisoformat(legacy["received_at"]) - timedelta(microseconds=1)
    feedback = ("-m", "domains.historical_performance.feedback", "--state-dir", state)
    lookup = (*feedback, "read-etf-observation", "--receipt-id", legacy["receipt_id"], "--as-of")
    run("original_02_before_first_receipt", *lookup, before_legacy.isoformat(), code=2,
        reason="RESEARCH_RECEIPT_NOT_VISIBLE", cwd=PORTAL)
    assert run("original_02_read_stored", *lookup, legacy["received_at"], cwd=PORTAL) == legacy
    assert run("original_02_duplicate", *feedback, "receive-etf-observation",
               "--case-id", legacy["case_id"], "--candidate-sha256", legacy["candidate_sha256"],
               "--source-receipt-sha256", legacy["source_receipt_sha256"], "--security-id", legacy["security_id"],
               "--listing-mic", legacy["listing_mic"], "--currency", legacy["currency"],
               "--as-of", legacy["candidate_available_at"], cwd=PORTAL) == legacy

    for label, folder in (("original",original), ("candidate",candidate)):
        run(f"{label}_frozen_stock", folder/"selection.py","--output",folder/"stocks",decode=False)
    files = sorted(p.name for p in (original/"stocks").iterdir())
    assert len(files) == 7 and files == sorted(p.name for p in (candidate/"stocks").iterdir())
    assert all((original/"stocks"/name).read_bytes() == (candidate/"stocks"/name).read_bytes() for name in files)

    native_probe = "import sys; from pathlib import Path; sys.path.insert(0,sys.argv[1]); from verify_spy_20230822 import native_02; native_02(Path(sys.argv[2]),Path(sys.argv[3]))"
    legacy_past = run("original_02_same_cut_stock_rejection", "-c", native_probe, ASSETS/"wave12",
                      PROJECT / registry["refs"]["historical_2023_probe"]["path"], state)
    assert legacy_past["control_same_period_stock_scores"] == 2880 and legacy_past["SPY_eligibility_rows"] == []
    case = registry["positive_case_id"]
    intake = (candidate/"selection.py","--etf-research-case")
    cutoff = datetime.fromisoformat(registry["frozen_at"])
    old_cut = (cutoff-timedelta(microseconds=1)).isoformat()
    run("candidate_before_research_pool",*intake,case,"--as-of",old_cut,code=2,
        reason="ETF_RESEARCH_POOL_NOT_YET_EFFECTIVE")
    positive = run("candidate_exact_research_cut",*intake,case,"--as-of",cutoff.isoformat())
    assert run("candidate_reopen_read",*intake,case,"--as-of",datetime.now(timezone.utc).isoformat()) == positive
    assert positive["research_score"] == legacy["research_score"] and positive["valid_score_count"] == 1
    assert positive["target_status"] == "NO_ANALYSIS_TARGET" and positive["order_authorization"] is False
    assert positive["analysis_target"] is positive["order_target"] is positive["actual_trade_price"] is None
    assert all(positive[key] is None for key in ("decision_at","earliest_execution_at","risk_policy_version","funding_version"))
    history = read(PROJECT / registry["refs"]["historical_2023_probe"]["path"])
    blocked = run("candidate_historical_2023_rejects",*intake,registry["historical_case_id"],"--as-of",
                  history["historical_decision_probe_at"],code=2,reason="ETF_HISTORICAL_ADMISSION_UNPROVEN")
    assert blocked["research_score"] is blocked["analysis_target"] is blocked["order_target"] is None
    historical_ref = registry["refs"]["historical_2023_probe"]
    run("original_03_keeps_2023_rejection","-m","domains.user_config.replay",
        "--policy-db",state/"policies.sqlite3","start","--policy-scope","value",
        "--packet",PROJECT/historical_ref["path"],"--packet-sha256",historical_ref["sha256"],
        code=2,reason="HISTORICAL_PACKET_NOT_APPROVED",cwd=PORTAL)
    run("candidate_unknown_case",*intake,"unapproved","--as-of",cutoff.isoformat(),code=2,reason="ETF_RESEARCH_CASE_UNKNOWN")
    run("candidate_future_cutoff",*intake,case,"--as-of","2100-01-01T00:00:00Z",
        code=2,reason="ETF_RESEARCH_CUTOFF_IN_FUTURE")
    run("candidate_no_admission_flag",*intake,case,"--as-of",cutoff.isoformat(),"--admission-id","fake",code=2,
        decode=False,reason="selection.py: error: --etf-research-case requires --as-of and accepts no --admission-id")

    altered = candidate/"etf_control.json"
    original_registry = altered.read_bytes()
    altered.write_bytes(original_registry+b" ")
    run("candidate_tampered_registry",*intake,case,"--as-of",cutoff.isoformat(),code=2,reason="CONTENT_BINDING_MISMATCH")
    altered.write_bytes(original_registry)
    tamper_path = output/"candidate"/registry["refs"]["original_02_receipt"]["path"]
    original_receipt = tamper_path.read_bytes()
    tamper_path.write_bytes(original_receipt+b" ")
    run("candidate_tampered_actual_02_receipt",*intake,case,"--as-of",cutoff.isoformat(),code=2,
        reason="CONTENT_BINDING_MISMATCH")
    tamper_path.write_bytes(original_receipt)
    # Explicitly install each alternate seal only inside a child test process to exercise
    # the business invariants beyond the normal outer digest check.
    semantic_probe = """
import json
from pathlib import Path
import sys
sys.path.insert(0, sys.argv[1])
import etf_intake
etf_intake.CONTROL = Path(sys.argv[2])
etf_intake.CONTROL_SHA = sys.argv[3]
try:
    body, code = etf_intake.receive(Path(sys.argv[4]), sys.argv[5], sys.argv[6])
except ValueError as error:
    body, code = {"status": "REJECTED", "reason": str(error)}, 2
print(json.dumps(body))
raise SystemExit(code)
"""
    for label, replacement, expected in (
        ("forged_execution_grant", {"approved_execution_strategy":"forged"}, "ETF_RESEARCH_STRATEGY_AUTHORIZATION_MISMATCH"),
        ("forged_funds_version", {"funding_version":"v_fake"}, "ETF_RESEARCH_STRATEGY_AUTHORIZATION_MISMATCH"),
        ("wrong_pool_binding", {"pool_sha256":"0"*64}, "ETF_RESEARCH_STRATEGY_AUTHORIZATION_MISMATCH"),
        ("wrong_native_receipt_id", {"original_02_receipt_id":"0"*64}, "ETF_SOURCE_PERMISSION_OR_RECEIPT_MISMATCH"),
    ):
        invalid = output / (label + ".json")
        raw = json.dumps({**registry, "control":{**registry["control"],**replacement}}).encode()
        invalid.write_bytes(raw)
        run(label,"-c",semantic_probe,candidate,invalid,sha(invalid),output/"candidate",case,cutoff.isoformat(),
            code=2,reason=expected)
    for label, text, expected in (
        ("stock_at_etf_ingress", registry["score_csv"].replace("SHARADAR:118691","SHARADAR:123496"),
         "INELIGIBLE_OR_UNKNOWN_SECURITY"),
        ("altered_etf_score_clock", registry["score_csv"].replace(registry["batch_metadata"]["signal_available_at"], old_cut),
         "SCORE_CLOCK_MISMATCH"),
    ):
        invalid = output / (label + ".json")
        invalid.write_text(json.dumps({**registry,"score_csv":text,"score_csv_sha256":sha256(text.encode()).hexdigest()}))
        run(label,"-c",semantic_probe,candidate,invalid,sha(invalid),output/"candidate",case,cutoff.isoformat(),
            code=2,reason=expected)
    assert all(sha(path) == digest for path,digest in sources.items())
    assert all(sha(state/path.name) == sha(path) for path in (ORIGINAL_STATE, POLICY_STATE))
    (output/"verification.json").write_text(json.dumps({
        "commands":commands,"positive":positive,"2023_refusal":blocked,
        "exact_original_stock_output_sha256":{name:sha(original/"stocks"/name) for name in files},
        "2023_original_workflow":legacy_past,
        "source_recalculations":independent_source_readback(registry),
        "original_read_only_input_sha256":{str(path):digest for path,digest in sources.items()},
        "new_targets":0,"new_orders":0,"original_files_unchanged":True,
    },ensure_ascii=False,indent=2)+"\n")
    print(f"Verified {len(commands)} native commands and {len(files)} byte-identical original outputs")


if __name__ == "__main__":
    leaf, = sys.argv[1:]
    assert leaf not in {"", ".", ".."} and Path(leaf).name == leaf
    sys.path.insert(0, str(ASSETS/"wave12"))
    out = HERE/leaf
    out.mkdir()
    verify(out)
