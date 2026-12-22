"""Read current native 01/02 handoff and backdated controls without registering a card."""
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import csv
import json
from pathlib import Path
import shutil
import subprocess
import sys

import pandas as pd
import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
SEL = HERE.parent
RESEARCH = SEL.parent / "research"
PORTAL = ROOT / "05_数据与运行支撑/Investment_OS_2.0"
OLD = RESEARCH / "wave23/moderator_20261208_1424"
FINAL = RESEARCH / "wave27/moderator_canonical_1602"
MASTER = ROOT / "因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv"
NATIVE = SEL / "selection.py"
GATE = SEL / "judgment_target.py"
FACTORS = ("Mom12m", "AssetGrowth")
SUBJECTS = {
    "mara-mom12m-202105": (192581, "0001507605", ("202105",)),
    "amtx-russell-reconstitution-short-term-202106": (198722, "0000738214", ("202106",)),
    "macys-short-term-2024q3": (198461, "0000794367", ("202411", "202412")),
    "macys-value-202411": (198461, "0000794367", ("202410", "202411")),
    "citi-value-2024q3": (198215, "0000831001", ("202409", "202410")),
    "zoom-20230822-pre-open": (110958, "0001585521", ("202307", "202308")),
    "nvda-2026q3": (196754, "0001045810", ("202512",)),
    "brpa-charter-extension-202104": (121393, "0001719406", ("202104",)),
}
SEEDS = {
    NATIVE: "b6d41a09f7323ab81822b00f0cf227817623915ce3785f91342bfb0677b6f3e5",
    GATE: "f6c8f95e177eb3a56042df65a18b7d6fdf8041a3e6cc8834dbc2c612f116e6f2",
    SEL / "policy.json": "89c7dac021353d41f21e9b40730acccedbc86c5587628ac55bea6ee28fd9d788",
    OLD / "matrix.json": "6824a21742788ec15685a0e9debf25e69d1aaae03dfec527ff24ca6f50185cb9",
    FINAL / "CANONICAL_READBACK.json": "d40bfb4889de6e40d42f893af7ce11295a18b0dc1e8294751885831e25c5a585",
    FINAL / "state/feedback_receipts.sqlite3": "af207c173f5d9117b6ee93e7722a36e294ff0f3a96c31fe4feb3e1742eb297d9",
    MASTER: "d2e27eda5c7ac49ad91d2602a3ab04d79e8f997006d63b4386ae2b3ed5b4d928",
    RESEARCH / "wave26/moderator_independent_1554/audit.json":
        "060173f052441ed893fbdcc945917232e9deca9a0e4980b5e0c7252142753b58",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def module(name, path):
    spec = spec_from_file_location(name, path)
    target = module_from_spec(spec)
    spec.loader.exec_module(target)
    return target


def run(args, cwd, expected, reason, label, commands):
    argv = [sys.executable, "-B", *map(str, args)]
    proc = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, timeout=45)
    out = json.loads(proc.stdout) if proc.stdout.strip() else None
    commands.append({"name": label, "argv": argv, "cwd": str(cwd), "exit_code": proc.returncode,
                     "stderr": proc.stderr, "output": out})
    require(proc.returncode == expected and (reason is None or out and out.get("reason") == reason),
            f"{label}:unexpected native result {proc.returncode} {proc.stdout} {proc.stderr}")
    return out


def score_batches(native, cases, covered):
    contract, refs, _, source, _ = native.load_source()
    score_file = contract["inputs"]["scores"]["path"]
    eligibility_file = contract["inputs"]["eligibility"]["path"]
    months = sorted({p for _, _, group in SUBJECTS.values() for p in group})
    ids = sorted({n for n, _, _ in SUBJECTS.values()})
    columns = ["score_month", "permaticker", "security_id", "eligible", "category_snapshot",
               "ticker_canonical", "exchange_reconstructed", "eligibility_asof_utc", "eligibility_reason"]
    lookup = {(str(r["score_month"]), r["security_id"]): r for r in pq.read_table(
        eligibility_file, columns=columns, filters=[
            ("score_month", "in", list(map(int, months))), ("permaticker", "in", ids),
        ]).to_pylist()}
    batches = {}
    inputs = {Path(score_file), Path(eligibility_file), Path(refs["calendar"]["path"]),
              native.CONTRACT, native.EXPORT / "manifest.json", native.EXPORT / "input_bindings.json"}
    for period in months:
        eligibility = pq.read_table(eligibility_file, columns=["security_id"], filters=[
            ("score_month", "==", int(period)), ("eligible", "==", True)]).to_pylist()
        eligible = {r["security_id"] for r in eligibility}
        canon = pd.read_parquet(score_file, filters=[("period_id", "==", period)])
        for factor in FACTORS:
            entry = source[(factor, period)]
            meta_path = Path(entry["metadata"]["path"])
            meta = json.loads(native.checked_bytes(entry["metadata"], meta_path))
            raw = native.checked_bytes(meta["files"]["scores.csv"])
            as_of = native.instant(meta["signal_available_at"])
            scores = native.receive_scores(entry, meta, raw, eligible, as_of)
            relevant = canon.loc[canon.factor_id.eq(factor)]
            pinned = dict(zip(relevant.security_id, relevant.score, strict=True))
            require(len(relevant) == len(pinned) == len(scores) and pinned == {k: float(v) for k, v in scores.items()}
                    and relevant.signal_available_at.map(native.instant).eq(as_of).all(),
                    "FROZEN_BOUND_SCORE_OR_CLOCK_DIFFERS")
            ranks = {s: i for i, s in enumerate(native.ranked(scores, len(scores)), 1)}
            inputs.update((meta_path, Path(meta["files"]["scores.csv"]["path"])))
            batches[factor, period] = (meta, ranks, scores)

    result = {}
    for case in cases:
        case_id = case["case_id"]
        number, cik, periods = SUBJECTS[case_id]
        sid = f"SHARADAR:{number}"
        require(case["security_id"].split(":")[1] == cik, "ISSUER_CIK_DIFFERS")
        decision = pd.Timestamp(case["decision_at"])
        observations = []
        for period in periods:
            eligibility = lookup.get((period, sid))
            for factor in FACTORS:
                meta, ranks, scores = batches[factor, period]
                mark = pd.Timestamp(meta["signal_available_at"])
                score = scores.get(sid)
                root_target = covered.get((factor, period))
                slot = next((i for i in root_target["target"]["positions"] if i["security_id"] == sid), None
                            ) if root_target else None
                native_target_exact = root_target if slot and mark == decision else None
                if native_target_exact:
                    require(str(score) == slot["score"] and ranks[sid] == slot["rank"] and slot["target_weight"] == "0.1",
                            "ORIGINAL_02_TARGET_POSITION_MISMATCH")
                observations.append({
                    "period": period, "factor": factor, "batch_id": meta["batch_id"],
                    "available_at_vendor_replay": meta["signal_available_at"],
                    "decision_clock_relation": "EXACT" if mark == decision else "PRIOR" if mark < decision else "LATER",
                    "frozen_rank": ranks.get(sid), "frozen_score": str(score) if score is not None else None,
                    "score_batch_count": len(scores),
                    "frozen_02_root_target_id_if_same_security_and_decision":
                        native_target_exact["target_id"] if native_target_exact else None,
                    "root_target_weight_if_same_security_and_decision": slot["target_weight"] if native_target_exact else None,
                    "frozen_membership": eligibility,
                    "capability": "frozen supplier time; contemporaneous project receipt is unknown",
                })
        result[case_id] = observations
    return result, inputs


def native_selection_replays(native):
    baseline = load(SEL / "candidates/receipts.json")
    covered = {}
    for i, (intake, envelope) in enumerate(native.build_candidates()):
        key = intake["factor_id"], intake["period_id"]
        require(intake == baseline[i] and envelope == load(SEL / "candidates" / f"{key[0]}-{key[1]}.json"),
                "ORIGINAL_02_REPLAY_MISMATCH")
        covered[key] = envelope
    require(len(covered) == len(baseline) == 6, "ROOT_CANDIDATE_SET_CHANGED")
    return covered, sum(r["valid_score_count"] for r in baseline)


def card_files(case_paths):
    citi = load(RESEARCH / "wave10/replay.json")
    zoom = load(RESEARCH / "wave13/verification.json")
    wrappers = HERE / "original_card_wrappers"
    wrappers.mkdir(exist_ok=True)
    for name, card in (("citi", citi["cards"]["initial"]), ("zoom", zoom["research_card"])):
        path = wrappers / f"{name}.json"
        write(path, {"card": card})
        case_paths[name] = path
    return citi, zoom


def managed_receipt_checks(commands):
    state = HERE / "isolated_state"
    state.mkdir(exist_ok=True)
    source_db = FINAL / "state/feedback_receipts.sqlite3"
    local_db = state / source_db.name
    shutil.copyfile(source_db, local_db)
    known = load(FINAL / "canonical_accept.json")
    real = load(FINAL / "CANONICAL_READBACK.json")
    require(known["receipt_id"] == real["receipt_id"] and known["received_at"] == real["first_current_receipt"],
            "AMTX_CANONICAL_RECEIPT_MISMATCH")
    cli = ["-m", "domains.historical_performance.feedback", "--state-dir", state]
    for label, cutoff in (
        ("AMTX original decision cutoff", known["decision_at"]),
        ("AMTX before actual supplement receipt", (
            datetime.fromisoformat(known["received_at"]) - timedelta(microseconds=1)).isoformat()),
    ):
        run([*cli, "read-research", "--receipt-id", known["receipt_id"], "--as-of", cutoff],
            PORTAL, 2, "RESEARCH_RECEIPT_NOT_VISIBLE", label, commands)
    accepted = run([*cli, "read-research", "--receipt-id", known["receipt_id"], "--as-of", known["received_at"]],
                   PORTAL, 0, None, "AMTX actual first visibility", commands)
    require(accepted == known and accepted["historical_project_ingestion_at"] is None
            and accepted["analysis_target"] is accepted["order_target"] is None and not accepted["order_authorization"],
            "AMTX_RESEARCH_RECEIPT_WAS_PROMOTED_OR_CHANGED")
    receive = [*cli, "receive-research", "--case-id", known["case_id"]]
    wrong = load(SEL / "candidates/Mom12m-202105.json")["target_id"]
    run([*receive, "--card-id", known["card_id"], "--target-id", wrong], PORTAL, 2,
        "RESEARCH_SUPPLEMENT_PARENT_BINDING_MISMATCH",
        "AMTX supplement with actual MARA-containing target and wrong decision", commands)
    original = load(RESEARCH / "wave17/amtx_managed_case.json")
    original_cli = [*cli, "receive-research", "--case-id", original["case_id"]]
    run([*original_cli, "--card-id", original["card"]["card_id"], "--target-id", wrong], PORTAL, 2,
        "RESEARCH_TARGET_BINDING_MISMATCH", "AMTX original with actual MARA-containing root target", commands)
    mara_card = load(RESEARCH / "wave14/mara_case.json")["card"]["card_id"]
    run([*original_cli, "--card-id", mara_card, "--target-id", known["original_02_target_id"]], PORTAL, 2,
        "RESEARCH_CARD_BINDING_MISMATCH", "MARA card attached to actual AMTX target", commands)
    repetition = run([*receive, "--card-id", known["card_id"], "--target-id", known["original_02_target_id"]],
                     PORTAL, 0, None, "AMTX native same binding idempotent", commands)
    require(repetition == known and sha(local_db) == sha(source_db), "DUPLICATE_CHANGED_RECEIPT_STATE")
    return known


def reject(call, reason):
    try:
        call()
    except ValueError as exc:
        require(str(exc) == reason, f"Unexpected gate result: {exc}")
        return reason
    raise ValueError(f"Gate accepted unexpected input: {reason}")


def actual_clock_controls(gate, receipt, amtx_audit):
    decision = receipt["decision_at"]
    # This directly invokes the native clock guard. The supplied timestamps came
    # from the real historical case and later receipt, never from a fake admission.
    card_times = {"decision_at": decision, "effective_at": decision, "project_received_at": receipt["received_at"]}
    late_card = reject(lambda: gate.validated_inputs(card_times, {}, {}), "CARD_RECEIVED_AFTER_DECISION")
    bar_open = amtx_audit["market"]["sessions"]["2021-07-01"]["open"].replace(" ", "T")
    after = amtx_audit["source_facts"]["actual_project_archival_at"]
    quotation_times = {"observed_at": bar_open, "available_at": bar_open, "project_received_at": after}
    late_bar = reject(lambda: gate.observed_by(quotation_times, gate.clock(decision), "QUOTE_NOT_KNOWN_BY_DECISION"),
                      "QUOTE_NOT_KNOWN_BY_DECISION")
    missing_receipt = reject(lambda: gate.observed_by({**quotation_times, "project_received_at": None},
                              gate.clock(decision), "QUOTE_NOT_KNOWN_BY_DECISION"), "UTC_CLOCK_REQUIRED")
    return {"actual_late_card_receipt": late_card, "later_session_open_clock": late_bar,
            "unknown_original_clock": missing_receipt,
            "control_scope": "Direct native guards using observed times to reject the attempted promotion. Archive timestamp is not a quote receipt."}


def market_details(case, citi, zm_card, amtx, m_short, m_withdraw):
    case_id = case["case_id"]
    observation = dict(case["market_observation"])
    cutoff = pd.Timestamp(case["decision_at"])
    if case_id == "amtx-russell-reconstitution-short-term-202106":
        daily = {row["date"]: row for row in amtx["market"]["daily_rows"]}
        observation.update({"decision_day_regular_close_reference_usd": daily["2021-06-30"]["closeunadj"],
                            "next_open_daily_reference_usd": daily["2021-07-01"]["open"],
                            "decision_minus_regular_close_seconds": 1,
                            "final_index_public_archive_at": amtx["source_facts"]["available_by_external_archive_at"],
                            "issuer_specific_passive_flow": None})
    elif case_id == "citi-value-2024q3":
        cap = Decimal(citi["cards"]["initial"]["case_buy_price_cap"])
        after = Decimal(citi["ex_post_next_open"]["open_usd"])
        require(cap == Decimal("62.76") and after == Decimal("63.44") and
                pd.Timestamp(citi["ex_post_next_open"]["vendor_bar_label_utc"]) > cutoff, "CITI_OBSERVATION_CHANGED")
        observation.update({"reported_close_reference_usd": citi["cards"]["initial"]["reported_close_usd"],
                            "next_open_minus_research_ceiling_usd": str(after - cap),
                            "withdrawal_effective_at": citi["transition"]["effective_at"]})
    elif case_id == "macys-short-term-2024q3":
        accepted_at = m_short["issuer_item_8_01_record"]["accepted_at_utc"]
        receipt_lag = (pd.Timestamp(accepted_at) - cutoff).total_seconds()
        require(receipt_lag == 141 and m_short["strict_historical_project_intake_at"] is None,
                "MACYS_SEC_DOCUMENT_CUTOFF_CHANGED")
        observation.update({"edgar_acceptance_utc": accepted_at, "edgar_acceptance_after_cutoff_seconds": int(receipt_lag)})
    elif case_id == "macys-value-202411":
        withdrawn = m_withdraw["change"]["effective_at"]
        require(cutoff < pd.Timestamp(withdrawn) < pd.Timestamp(case["observation_session_open"]),
                "MACYS_WITHDRAWAL_NO_LONGER_BEFORE_NEXT_OPEN")
        observation["withdrawn_at_before_planned_open"] = withdrawn
    elif case_id == "zoom-20230822-pre-open":
        book = load(RESEARCH / "wave13/preopen.json")["observations"]["research_cutoff"]["order_observation"]
        ask = book["best_among_tracked_only"]["sell"]
        removed, event = pd.Timestamp(observation["tracked_sell_removed_at"]), pd.Timestamp(ask["added"]["vendor_receive_at"])
        require(event < cutoff < removed < pd.Timestamp(observation["loo_cutoff"])
                and book["is_full_book_or_nbbo"] is False and ask["remaining_shares"] == 965
                and zm_card["research_card"]["strict_historical_project_receive"] is None, "ZOOM_PARTIAL_ASK_CLOCK_CHANGED")
        observation.update({"partial_tracked_offer_usd": ask["price_usd"], "partial_tracked_offer_size": ask["remaining_shares"],
                            "historical_vendor_offer_clock": str(event.isoformat()),
                            "dropped_offer_after_decision_nanoseconds": (removed - cutoff).value,
                            "full_book_or_nbbo": False})
    observation.update({"historical_executable_offer_usd": None, "historical_executable_offer_size": None,
                        "historical_project_quote_receipt_at": None, "execution_price_cap": None})
    return observation


def main():
    for path, pinned in SEEDS.items():
        require(sha(path) == pinned, f"SOURCE_DRIFT:{path.name}")
    cases = load(OLD / "matrix.json")["cases"]
    require({c["case_id"] for c in cases} == SUBJECTS.keys(), "BOUND_CASE_SCOPE_CHANGED")
    native = module("canonical_02_selection", NATIVE)
    gate = module("canonical_02_judgment_gate", GATE)
    require(not gate.HISTORICAL_ADMISSIONS, "ADMISSION_REGISTRY_CHANGED_REQUIRES_BASELINE_REVIEW")
    targets, replay_count = native_selection_replays(native)
    scores, inputs = score_batches(native, cases, targets)
    with MASTER.open(newline="", encoding="utf-8") as handle:
        ids = {str(n) for n, _, _ in SUBJECTS.values()}
        securities = {r["permaticker"]: r for r in csv.DictReader(handle) if r["permaticker"] in ids}
    require(securities.keys() == ids, "FROZEN_SECURITY_MASTER_COVERAGE_CHANGED")
    commands = []
    accepted = managed_receipt_checks(commands)
    amtx_path = RESEARCH / "wave26/moderator_independent_1554/audit.json"
    amtx = load(amtx_path)
    m_short_path = RESEARCH / "wave21/moderator_refusal/decision_evidence.json"
    m_short = load(m_short_path)
    withdrawn_path = RESEARCH / "moderator_verify_001/01_value_withdraw.json"
    withdrawn = load(withdrawn_path)
    case_paths = {
        "mara-mom12m-202105": RESEARCH / "wave14/mara_case.json",
        "amtx-russell-reconstitution-short-term-202106": RESEARCH / "wave17/amtx_managed_case.json",
        "macys-value-202411": RESEARCH / "moderator_verify_001/01_value_initial.json",
        "nvda-2026q3": RESEARCH / "wave8/temporary_intake.json",
        "brpa-charter-extension-202104": OLD / "brpa_envelope.json",
    }
    citi, zoom = card_files(case_paths)
    case_paths["citi-value-2024q3"] = case_paths.pop("citi")
    case_paths["zoom-20230822-pre-open"] = case_paths.pop("zoom")
    short_wrapper = HERE / "original_card_wrappers/macys_short.json"
    write(short_wrapper, {"card": m_short["native_decision"]})
    case_paths["macys-short-term-2024q3"] = short_wrapper
    used_cases = []
    shortest = {
        "mara-mom12m-202105": "Locate an original 2021-05-28 20:00:01 UTC same-series qualified 01 receipt bundle and firm same-CUSIP offer at the original cutoff; then check limit, policy and account evidence.",
        "amtx-russell-reconstitution-short-term-202106": "Original historical 01 intake/version journal and a firm, licensed AMTX offer still valid one second after close on 2021-06-30. Then bind card cap, same-strategy eligibility/permission and contemporaneous NAV, cash and holdings.",
        "macys-short-term-2024q3": "A pre-existing approved XNYS research universe, target and same-decision score are required under this workflow; additionally prove a source actually received by cutoff and a timed firm offer, version and limits.",
        "macys-value-202411": "First require documented XNYS research coverage and an exact-decision root. For next-open use, the withdrawn card would require a new valid received version and quote.",
        "citi-value-2024q3": "First require an approved XNYS native score and root target at the exact decision. The researched price ceiling and later daily bar do not establish a firm offer; obtain contemporaneous card receipt and real quote/limit evidence if a matching target exists.",
        "zoom-20230822-pre-open": "Find an authorized exact-decision native score/target; July and August monthly records do not have the event clock. A licensed complete executable offer with actual historical intake and policy/funds remains necessary.",
        "nvda-2026q3": "Original frozen producer ends in 2025. Exact approved 2026 score and target, same-security native firm offer, card and account receipts remain necessary.",
        "brpa-charter-extension-202104": "Find original historical 01 receipt and a firm BRPA common quote for CUSIP 089482103 with real project reception. Keep split-shares and later successor history separate.",
    }
    for case in cases:
        case_id = case["case_id"]
        path = case_paths[case_id]
        card = load(path)["card"]
        number, cik, periods = SUBJECTS[case_id]
        master = securities[str(number)]
        id_key = f"SHARADAR:{number}"
        historical_identity = master["current_company_cik_candidate"] == cik
        if case_id == "brpa-charter-extension-202104":
            official = case["public_evidence"][0]
            historical_identity = (official["old_cusip"] in master["cusips"].split()
                                   and official["permanent_security_id"] == card["instrument_id"]
                                   and official["security_id"] == id_key
                                   and official["symbol"] == "BRPA"
                                   and official["observations"]["common_stock_distinct_from_unit_right_warrant"])
        require(historical_identity and card["instrument_id"] == case["security_id"]
                and card["decision_at"] == case["decision_at"] and card["card_id"] == case["card_id"],
                f"{case_id}:ORIGINAL_CARD_IDENTITY_OR_CUTOFF_DIFFERS")
        out = run([NATIVE, "--judgment-card", path, "--admission-id", "wave25-unregistered-review"],
                  ROOT, 2, "ANNOTATION_OR_UNQUALIFIED_CARD", case_id, commands)
        theoretical_targets = [a for a in scores[case_id] if a["frozen_02_root_target_id_if_same_security_and_decision"]]
        require({a["frozen_02_root_target_id_if_same_security_and_decision"] for a in theoretical_targets}
                == {a["target_id"] for a in case["frozen_02_matches"]}, "ORIGINAL_TARGET_MATCH_SCOPE_CHANGED")
        used_cases.append({
            "case_id": case_id, "ticker_at_judgment": case["symbol"], "security_id": id_key,
            "issuer_cik": cik, "card_id": card["card_id"], "card_purpose": card["purpose"], "path": card["path"],
            "card_status": card["decision"], "cutoff_at": case["decision_at"],
            "score_observations": scores[case_id], "native_candidate_output": out,
            "legacy_card_reference_ceiling_usd": case["research_reference_cap_usd"],
            "price_and_session": market_details(case, citi, zoom, amtx, m_short, withdrawn),
            "known_material_archival_at": case["known_source_archive_at"],
            "actual_historical_project_intake_at": None, "analysis_target": None, "order_target": None,
            "shortest_next_evidence": shortest[case_id],
        })

    final_supplement = RESEARCH / "wave27/amtx_final_membership_registration.json"
    actual_amtx_v2_card = load(final_supplement)["card"]
    require(actual_amtx_v2_card["card_id"] == accepted["card_id"]
            and actual_amtx_v2_card["licensed_score_security_id"] == "SHARADAR:198722"
            and actual_amtx_v2_card["decision_at"] == accepted["decision_at"],
            "AMTX_V2_DURABLE_RECEIPT_SCOPE_DIFFERS")
    run([NATIVE, "--judgment-card", final_supplement, "--admission-id", "wave25-unregistered-review"],
        ROOT, 2, "ANNOTATION_OR_UNQUALIFIED_CARD", "AMTX real V2 supplement at original native target entry", commands)
    controls = actual_clock_controls(gate, accepted, amtx)
    require(len([case for case in used_cases if any(
            s["frozen_02_root_target_id_if_same_security_and_decision"] for s in case["score_observations"])]) == 3,
            "EXACT_02_MATCH_COUNT_CHANGED")
    for case in used_cases:
        if case["ticker_at_judgment"] in ("C", "M"):
            require(all(s["frozen_score"] is None and s["frozen_membership"]["eligibility_reason"]
                        == "NOT_NASDAQ_AT_MONTH_END" for s in case["score_observations"]), "NYSE_SCOPE_CHANGED")
    for path, pinned in SEEDS.items():
        require(sha(path) == pinned, f"SOURCE_CHANGED_DURING_REPLAY:{path.name}")

    inputs.update(set(SEEDS) | set(p for p in case_paths.values() if not p.is_relative_to(HERE)) | {
        final_supplement, FINAL / "canonical_accept.json", m_short_path, withdrawn_path, amtx_path,
        RESEARCH / "wave10/replay.json", RESEARCH / "wave13/preopen.json", RESEARCH / "wave13/verification.json",
        PORTAL / "domains/historical_performance/feedback.py",
        PORTAL / "domains/historical_performance/research_registration.py",
        *list((SEL / "candidates").glob("*.json")),
    })
    write(HERE / "verification.json", {
        "status": "NO_STRICT_NATIVE_ANALYSIS_TARGET",
        "case_results": used_cases,
        "canonical_amtx_supplement_readback": accepted,
        "judgment_gate_clock_controls": controls,
        "native_runs": commands,
        "native_02_replay_score_count": replay_count,
        "native_02_replay_target_count": len(targets),
        "exact_security_and_decision_count": 3,
        "real_qualified_cards": 0, "new_02_analysis_targets": 0, "new_orders": 0,
        "source_pins": [{"path": str(path), "sha256": sha(path)} for path in sorted(inputs)],
    })
    print(f"PASS: {len(commands)} native CLI calls, {len(used_cases)} real cases plus actual AMTX V2, "
          f"{replay_count} native replay scores. Three exact original 02 targets. Zero admitted cards or orders.")


if __name__ == "__main__":
    main()
