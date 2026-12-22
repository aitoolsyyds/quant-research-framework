"""Read frozen 01/02 evidence and test the unchanged native entrances."""
import csv
from datetime import datetime, timezone
from hashlib import file_digest
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
import json
from pathlib import Path
import re
import subprocess
import sys

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PROJECT = HERE.parents[4]
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
NATIVE_02 = HERE.parent / "selection.py"
CURRENT_CLOCK = HERE.parent / "judgment_target.py"
LEGACY_CLOCK = HERE.parent / "wave19/judgment_target.py"
LEGACY_SHA = "f6c8f95e177eb3a56042df65a18b7d6fdf8041a3e6cc8834dbc2c612f116e6f2"
ORIGINAL_RECEIPT = HERE / "RESULT.json"
sys.path[:0] = [str(HERE.parent), str(ENGINE)]

import judgment_target as gate
import selection as native
from domains.data_support import close_batches, managed_open_market
from domains.user_config import managed_close


def load(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def run(args, expected):
    argv = [sys.executable, "-B", *map(str, args)]
    result = subprocess.run(argv, cwd=PROJECT, capture_output=True, text=True, timeout=35)
    check(result.returncode == expected, f"{argv}: {result.returncode} {result.stderr}")
    return {"argv": argv, "exit": result.returncode, "body": json.loads(result.stdout)}


def refused(action, reason):
    try:
        action()
    except ValueError as exc:
        check(str(exc) == reason, f"unexpected refusal {exc!s}")
        return reason
    raise RuntimeError(f"expected refusal {reason}")


def epoch_ns(value):
    parts = re.fullmatch(r"(.{19})(?:\.(\d{1,9}))?Z", value)
    check(parts, f"invalid UTC nanosecond timestamp {value}")
    seconds = int(datetime.fromisoformat(parts[1] + "+00:00").timestamp())
    return seconds * 1_000_000_000 + int((parts[2] or "").ljust(9, "0"))


def compare_clocks(event_times, cutoff, ask_observed, historical_receive, archive_received):
    original_sha = digest(ORIGINAL_RECEIPT)
    current_sha = digest(CURRENT_CLOCK)
    original_pin = load(ORIGINAL_RECEIPT)["source_pins"][str(CURRENT_CLOCK.relative_to(PROJECT))]
    check(LEGACY_SHA == original_pin == digest(LEGACY_CLOCK), "legacy parser does not match the original audit pin")
    check(Path(gate.__file__).resolve() == CURRENT_CLOCK and current_sha != LEGACY_SHA,
          "current canonical parser must be loaded independently")
    spec = spec_from_file_location("_historical_02_clock_baseline", LEGACY_CLOCK)
    legacy = module_from_spec(spec)
    spec.loader.exec_module(legacy)

    exact_cut_alias = "2023-08-22T13:29:29.500000Z"
    check(epoch_ns(exact_cut_alias) == epoch_ns(cutoff) and gate.clock(cutoff) == gate.clock(exact_cut_alias),
          "the representations must denote the exact same decision")
    result = {"equivalent_microsecond_decision_boundary": exact_cut_alias, "versions": {}}
    for name, module, path, sha in (
        ("legacy_baseline", legacy, LEGACY_CLOCK, LEGACY_SHA),
        ("current_canonical", gate, CURRENT_CLOCK, current_sha),
    ):
        outcomes = {}
        for label, value in event_times.items():
            if module is legacy:
                outcomes[label] = {"input": value, "refusal": refused(lambda: module.clock(value), "UTC_CLOCK_REQUIRED")}
            else:
                formatted = module.clock(value).isoformat()
                check(epoch_ns(formatted.replace("+00:00", "Z")) == epoch_ns(value), f"precision loss for {label}")
                outcomes[label] = {"input": value, "accepted_utc": formatted}
        # Feed the vendor event clock into the current monitor. The legacy probe uses the
        # exact same decision boundary for both known clocks to reach its receipt validation.
        observed, available = ((exact_cut_alias, exact_cut_alias) if module is legacy
                               else (ask_observed, event_times["raw_ask_vendor_clock"]))
        bound = module.clock(exact_cut_alias)
        receipt = {}
        for label, received, reason in (
            ("missing_project_receive", historical_receive, "UTC_CLOCK_REQUIRED"),
            ("late_raw_archive", archive_received, "QUOTE_NOT_KNOWN_AT_DECISION"),
        ):
            row = {"observed_at": observed, "available_at": available, "project_received_at": received}
            receipt[label] = {"project_receive_input": received,
                              "refusal": refused(lambda: module.observed_by(row, bound, "QUOTE_NOT_KNOWN_AT_DECISION"), reason)}
        result["versions"][name] = {"path": str(path), "sha256": sha, "native_nanosecond_read": outcomes,
                                    "receipt_gate_observed": observed, "receipt_gate_available": available,
                                    "receipt_gate": receipt}
    check(digest(ORIGINAL_RECEIPT) == original_sha, "original receipt changed")
    return result, original_sha, current_sha


def score_reopen(cases):
    contract, _, _, indexed, schedule = native.load_source()
    eligibility = contract["inputs"]["eligibility"]["path"]
    scores = contract["inputs"]["scores"]["path"]
    records = []
    for security, case in cases.items():
        for old in case["score_observations"]:
            month, factor = old["period"], old["factor"]
            membership = pq.read_table(eligibility, filters=[
                ("score_month", "=", int(month)), ("security_id", "=", security),
            ]).to_pylist()
            rows = pq.read_table(scores, filters=[
                ("period_id", "=", month), ("factor_id", "=", factor),
                ("security_id", "=", security),
            ]).to_pylist()
            entry = indexed[factor, month]
            meta = json.loads(native.checked_bytes(entry["metadata"]))
            score_content = native.checked_bytes(meta["files"]["scores.csv"])
            exported, = [row for row in csv.DictReader(StringIO(score_content.decode()))
                         if row["security_id"] == security]
            check(len(membership) == len(rows) == 1 and membership[0]["eligible"]
                  and exported["score"] == old["frozen_score"]
                  and float(exported["score"]) == rows[0]["score"]
                  and native.instant(exported["signal_available_at"]) == schedule[factor, month],
                  f"frozen score or membership drift: {security}/{month}/{factor}")
            records.append({"security_id": security, "factor": factor, "period": month,
                            "score": exported["score"], "rank_from_verified_original_batch": old["frozen_rank"],
                            "eligible_in_frozen_reconstruction": membership[0]["eligible"],
                            "eligibility_asof": str(membership[0]["eligibility_asof_utc"]),
                            "eligibility_basis": membership[0]["eligibility_reason"],
                            "vendor_replay_available_at": schedule[factor, month].isoformat(),
                            "relation_to_01_cutoff": old["decision_clock_relation"],
                            "same_security_and_clock_target_id": old["frozen_02_root_target_id_if_same_security_and_decision"],
                            "weight_in_that_factor_target": old["root_target_weight_if_same_security_and_decision"]})
    return records


def kibot_daily():
    root = PROJECT / "因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30"
    dates = {"AMTX": {"06/30/2021", "07/01/2021"}, "ZM": {"08/22/2023"}, "MARA": {"05/28/2021", "06/01/2021"}}
    with (root / "price_manifest.jsonl").open() as handle:
        receipts = [row for row in map(json.loads, handle)
                    if row["symbol"] in dates and row["adjustment_mode"] == "raw" and row["status"] == "downloaded"]
    check({row["symbol"] for row in receipts} == dates.keys() and len(receipts) == len(dates), "daily receipt scope changed")
    out = {}
    for receipt in receipts:
        symbol = receipt["symbol"]
        path = root / "raw/kibot/raw" / (symbol + ".csv")
        check(Path(receipt["path"]) == path and digest(path) == receipt["sha256"]
              and receipt["timestamp_semantics"] == "session_date_America/New_York_not_publication_time",
              "daily source binding changed")
        with path.open(newline="") as handle:
            rows = [row for row in csv.reader(handle) if row[0] in dates[symbol]]
        check({row[0] for row in rows} == dates[symbol] and all(len(row) == 6 for row in rows), "daily quote scope changed")
        out[symbol] = {"daily_rows_date_open_high_low_close_volume": rows, **{
            key: receipt[key] for key in ("timestamp_semantics", "identity_status", "license_status", "downloaded_at_utc", "sha256")
        }}
    return out


def main():
    twelve, thirteen = (LANES / "research" / name for name in ("wave12", "wave13"))
    amtx_original = LANES / "research/wave26/moderator_independent_1554/audit.json"
    amtx_card = LANES / "research/wave27/amtx_final_membership_registration.json"
    amtx_current_receipt = amtx_card.parent / "moderator_canonical_1602/canonical_accept.json"
    prior = HERE.parent / "wave25/verification.json"
    zoom_card = HERE.parent / "wave25/original_card_wrappers/zoom.json"
    preopen = load(thirteen / "preopen.json")
    pre_archive = load(thirteen / "zip_preopen.json")
    payload = pre_archive["payload"]
    market = load(twelve / "opening_capture.json")
    open_archive = load(twelve / "pcap_capture.json")
    captures = (
        (thirteen / payload["name"], payload["size"], payload["sha256"]),
        (twelve / "public_xnas_prefix.zst", open_archive["bytes"], open_archive["sha256"]),
    )
    for path, size, sha in captures:
        check(path.stat().st_size == size and digest(path) == sha, f"archive drift: {path}")
    cut = preopen["observations"]["research_cutoff"]["order_observation"]
    loo = preopen["observations"]["before_loo"]["order_observation"]
    ask = cut["best_among_tracked_only"]["sell"]
    next_ask = loo["best_among_tracked_only"]["sell"]
    deleted, = preopen["research_sell_updates_before_loo"]
    cross = market["zm_opening_cross"]
    cut_ns, loo_ns = map(epoch_ns, [cut["cutoff_at"], loo["cutoff_at"]])
    ask_time = ask["added"]["vendor_receive_at"]
    check(not cut["is_full_book_or_nbbo"] and not loo["is_full_book_or_nbbo"]
          and epoch_ns(ask_time) == ask["added"]["vendor_receive_ns"] < cut_ns
          and cut_ns < deleted["vendor_receive_ns"] < loo_ns < cross["exchange_event_unix_ns"]
          and epoch_ns(deleted["vendor_receive_at"]) == deleted["vendor_receive_ns"]
          and epoch_ns(cross["vendor_receive_utc"]) == cross["vendor_receive_unix_ns"]
          and ask["order_reference"] == deleted["order_reference"] != next_ask["order_reference"]
          and ask["remaining_shares"] == deleted["removed_shares"]
          and market["historical_project_receive_at"] is None, "Zoom market scope/timing changed")
    clock_probes, original_receipt_sha, canonical_clock_sha = compare_clocks({
        "raw_ask_vendor_clock": ask_time, "raw_delete_vendor_clock": deleted["vendor_receive_at"],
        "raw_cross_vendor_clock": cross["vendor_receive_utc"], "raw_decision_clock": cut["cutoff_at"],
    }, cut["cutoff_at"], ask["added"]["exchange_event_at"], market["historical_project_receive_at"],
       pre_archive["captured_at"])
    one = run([twelve / "replay_funds_gate.py"], 0)
    check(one["body"]["decision"] == "historical_research_only"
          and one["body"]["isolated_funds_context"]["execution_target"] is None, "01 decision changed")
    one["body"] = {k: one["body"][k] for k in ("status", "decision", "recorded_locally_at", "eps_usd", "checks_passed")}
    rejections = [run([NATIVE_02, "--judgment-card", card, "--admission-id", "strict-clock-readonly"], 2)
                  for card in (zoom_card, amtx_card)]
    check(all(result["body"] == {"status": "REJECTED", "reason": "ANNOTATION_OR_UNQUALIFIED_CARD"}
              for result in rejections), "native 02 decision changed")
    old = load(prior)
    cases = {c["security_id"]: c for c in old["case_results"] if c["ticker_at_judgment"] in {"AMTX", "ZM"}}
    bounded_scores = score_reopen(cases)
    amtx = load(amtx_original)
    source_facts, original, amtx_market = (amtx[k] for k in ("source_facts", "original_native_result", "market"))
    old_receives = {c["label"]: c["body"] for c in original["commands"]
                    if c["label"] in {"true_historical_cutoff_archived", "first_archived_receipt", "fresh_now_native_research_intake"}}
    old_receives = {name: {key: body.get(key) for key in ("status", "reason", "received_at")}
                    for name, body in old_receives.items()}
    registry = managed_close.registry()
    close = close_batches.authority()
    pins = [prior, zoom_card, amtx_card, amtx_original, amtx_current_receipt, twelve / "research_evidence.json",
            twelve / "opening_capture.json", twelve / "pcap_capture.json", thirteen / "preopen.json",
            thirteen / "zip_preopen.json", NATIVE_02, CURRENT_CLOCK, LEGACY_CLOCK, ORIGINAL_RECEIPT,
            managed_close.REGISTRY, close_batches.AUTHORITY]
    report = {
        "verified_at": datetime.now(timezone.utc).isoformat(),
        "status": "BLOCKED_NO_STRICT_SAME_SECURITY_01_02_MATCH_IN_CHECKED_EVIDENCE",
        "scope": "POST_MERGE_CANONICAL_REPLAY_WITH_PINNED_PRE_MERGE_BASELINE",
        "original_receipt": {"path": str(ORIGINAL_RECEIPT), "sha256": original_receipt_sha},
        "prior_scope": {"research_cards_checked": len(old["case_results"]), "factor_targets_matching_card_security_and_time": old["exact_security_and_decision_count"]},
        "native_01_zoom": one, "native_02_rejections": rejections, "frozen_score_and_membership_reopens": bounded_scores,
        "zoom": {
            "security_id": "SHARADAR:110958", "issuer_release": load(twelve / "research_evidence.json")["release"],
            "decision_at": cut["cutoff_at"], "loo_ends_at": loo["cutoff_at"],
            "tracked_book_only": True, "tracked_ask_at_decision": ask, "tracked_ask_removed": deleted,
            "tracked_ask_before_loo": next_ask, "opening_cross": cross,
            "deletion_after_decision_ns": deleted["vendor_receive_ns"] - cut_ns,
            "deletion_before_loo_ns": loo_ns - deleted["vendor_receive_ns"],
            "cross_exchange_after_loo_ns": cross["exchange_event_unix_ns"] - loo_ns,
            "pcap_preopen_project_archive_at": pre_archive["captured_at"],
            "pcap_opening_project_archive_at": open_archive["captured_at"],
            "contemporaneous_project_receive_at": market["historical_project_receive_at"],
            "production_use_entitlement_proved": False, "eligible_executable_shares": None,
            "native_clock_controls": clock_probes,
        },
        "amtx": {
            "security_id": "SHARADAR:198722", "decision_at": cases["SHARADAR:198722"]["cutoff_at"],
            "market": {k: amtx_market[k] for k in ("signal_reference_quote", "project_received_2021_quote_at", "executable_qty")},
            "daily_references": [row for row in amtx_market["daily_rows"] if row["date"] in ("2021-06-30", "2021-07-01")],
            "source_clocks": {k: source_facts[k] for k in ("effective_at", "available_by_external_archive_at",
                              "first_universal_publication_at", "historical_project_received_at", "actual_project_archival_at")},
            "native_original_02_target": {"id": original["target_id"], **original["target_position"]},
            "original_02_research_receive_history": old_receives,
            "final_supplement_native_read_at": load(amtx_current_receipt)["received_at"],
        },
        "licensed_internal_daily_source_controls": kibot_daily(),
        "current_scope_readback": {
            "managed_run_registrations": len(registry["runs"]),
            "existing_licensed_market_purpose": close["valuation_basis"],
            "native_open_license_check": refused(lambda: managed_open_market.feed_authority(close, {}),
                                                 "05_OPEN_NO_APPROVED_ORIGINAL_OPEN_FEED"),
        },
        "raw_archives_verified": {str(path.relative_to(PROJECT)): sha for path, _, sha in captures},
        "source_pins": {str(path.relative_to(PROJECT)): digest(path) for path in pins},
        "new_01_qualified_cards": 0, "new_02_judgment_targets": 0, "new_orders": 0,
    }
    check(digest(ORIGINAL_RECEIPT) == original_receipt_sha and digest(CURRENT_CLOCK) == canonical_clock_sha
          and digest(LEGACY_CLOCK) == LEGACY_SHA, "receipt or clock versions drifted during the replay")
    (HERE / "POST_MERGE_READBACK.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(report["status"], report["verified_at"], len(bounded_scores), "score/member observations")


if __name__ == "__main__":
    main()
