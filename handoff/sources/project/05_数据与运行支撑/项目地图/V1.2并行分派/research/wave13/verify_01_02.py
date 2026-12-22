"""Read the native 01 and 02 paths using one historical research case and a synthetic control."""
from contextlib import closing
from datetime import datetime
from decimal import Decimal, ROUND_FLOOR
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

from inspect_preopen import HERE, LOO, MOO, RESEARCH_NS, stamp


PROJECT = HERE.parents[4]
MAP = HERE.parents[2]
RESEARCH = HERE.parent
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
BASE = MAP / "V1.2_P2固定样例联验/one_command_run_001"
STATE = RESEARCH.parent / "portal/wave11/moderator_recheck/managed-state/policies.sqlite3"
P2 = PROJECT / "02_因子研究与量化选股/V1.2选股制作/build_p1_target.py"
ALT = RESEARCH.parent / "selection/moderator_score_reproduction_receipt.json"
FEEDBACK = MAP / "V1.2中控联调/portal_canonical_acceptance/feedback_canonical_readback/verification.json"
sys.path.insert(0, str(PORTAL))
from domains.user_config.store import ACCOUNT, SCHEMA, SimulationPolicies


def read(path):
    return json.loads(path.read_bytes())


def checksum(path):
    return sha256(path.read_bytes()).hexdigest()


def range_state(path):
    prior = checksum(path)
    with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro&immutable=1", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert SimulationPolicies.read_record(db, "namespace", SCHEMA)["account_id"] == ACCOUNT
        versions = SimulationPolicies.read_owner(db, "config", ACCOUNT)
    assert checksum(path) == prior
    return versions, prior


def native_card(wave12, receipt, observed):
    card = {
        "publisher": "01", "purpose": "bounded_public_historical_research",
        "path": "short_term", "decision": "historical_research_only",
        "security_class": "class_a_common_stock", "instrument_id": wave12["security"]["instrument_id"],
        "symbol": "ZM", "decision_at": stamp(RESEARCH_NS),
        "research_observation_ends_at": wave12["research_monitoring_ends_at"], "valid_until": None,
        "vendor_receive_at": observed["last_visible_indication"]["vendor_receive_at"],
        "source_archived_at": receipt["captured_at"], "strict_historical_project_receive": None,
        "buy_price_cap": None, "executable_quote_usd": None, "execution_eligible": False,
        "order_target": None, "source_specific_eps_surprise_usd": wave12["eps_usd"]["difference"],
    }
    card_id = sha256(json.dumps(card, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {**card, "card_id": card_id}


def main():
    evidence = read(HERE / "preopen.json")
    receipt = read(HERE / "zip_preopen.json")
    wave12 = read(RESEARCH / "wave12/funds_gate.json")
    previous_control = read(BASE / "02_target.json")
    alternate, feedback = read(ALT), read(FEEDBACK)
    moo, research, loo = (evidence["observations"][s] for s in ("before_moo", "research_cutoff", "before_loo"))
    early_sell = moo["order_observation"]["best_among_tracked_only"]["sell"]
    late_sell = loo["order_observation"]["best_among_tracked_only"]["sell"]
    research_sell = research["order_observation"]["best_among_tracked_only"]["sell"]
    noii = evidence["zm_open_noii"]
    first_full = next(x for x in noii if x["event_ns"] >= MOO)
    card = native_card(wave12, receipt, research)

    checks = []

    def check(ok, name):
        if not ok:
            raise ValueError(name)
        checks.append(name)

    check(evidence["status"] == "PASS_NATIVE_PREOPEN_RESEARCH_ONLY" and evidence["mold_gap_count"] == 0
          and len(noii) == 138 and evidence["packets"] == 2831851,
          "date-matched complete pre-open sample binds security and feed sequence")
    check(moo["last_visible_indication"]["current_reference_usd"] == "67.2600"
          and moo["last_visible_indication"]["near_usd"] is None
          and loo["last_visible_indication"]["current_reference_usd"] == "67.1100"
          and loo["last_visible_indication"]["near_usd"] == "67.0100", "early and full NOII are kept distinct")
    check(moo["last_visible_indication"]["vendor_receive_ns"] < MOO < first_full["vendor_receive_ns"] < LOO
          and loo["last_visible_indication"]["vendor_receive_ns"] < LOO,
          "first full 09:28 indication cannot travel backwards through the MOO cutoff")
    check(early_sell["price_usd"] == "67.2000" and early_sell["remaining_shares"] == 100
          and early_sell["added"]["vendor_receive_ns"] < MOO
          and late_sell["price_usd"] == "67.3200" and late_sell["remaining_shares"] == 100
          and late_sell["added"]["vendor_receive_ns"] < LOO
          and not moo["order_observation"]["is_full_book_or_nbbo"]
          and not loo["order_observation"]["is_full_book_or_nbbo"],
          "visible order witnesses are native, received before cutoffs, and limited to integrated window")
    check(research["last_visible_indication"]["vendor_receive_ns"] < RESEARCH_NS
          and research_sell["added"]["vendor_receive_ns"] < RESEARCH_NS
          and card["source_archived_at"].startswith("2026-")
          and card["strict_historical_project_receive"] is None and not card["execution_eligible"]
          and all(card[key] is None for key in ("buy_price_cap", "executable_quote_usd", "order_target")),
          "vendor receive can support only a historical research cutoff, no historical project intake or execution")
    witnessed_removal = evidence["research_sell_updates_before_loo"]
    check(research_sell["price_usd"] == "67.1700" and research_sell["remaining_shares"] == 965
          and research_sell["order_reference"] != late_sell["order_reference"]
          and len(witnessed_removal) > 0 and all(
              RESEARCH_NS <= row["vendor_receive_ns"] < LOO for row in witnessed_removal)
          and sum(row["removed_shares"] for row in witnessed_removal) == research_sell["remaining_shares"],
          "earlier visible offer is fully removed before the final LOO cutoff")
    check(Decimal(wave12["native_event"]["price_usd"]) != Decimal(loo["last_visible_indication"]["near_usd"])
          and wave12["observations"]["loo_cutoff"]["opening_reference_usd"] is None,
          "pre-open indication differs from the eventual cross, whose price was not readable at either cutoff")

    versions, database_hash = range_state(STATE)
    decision = card["decision_at"]
    historical_states = {}
    for scope in ("value", "short_term", "combined"):
        state = SimulationPolicies.state_for(versions, scope, decision)
        check(state["effective_status"] == "missing" and state["effective"] is None and not state["versions"],
              f"no saved {scope} account policy at the real 2023 cutoff")
        historical_states[scope] = state["effective_status"]
    positive_date = "2026-12-07T16:31:58.671353Z"
    example = SimulationPolicies.state_for(versions, "short_term", positive_date)["effective"]
    check(example["budget"] == "1000" and example["currency"] == "USD" and example["saved_at"] == positive_date,
          "same read-only store finds the later genuine sample configuration")
    gross_cap = Decimal(research_sell["price_usd"])
    model_budget = Decimal(example["budget"])
    shares = (model_budget / gross_cap).to_integral_value(rounding=ROUND_FLOOR)
    check((shares, shares*gross_cap, (shares+1)*gross_cap) ==
          (Decimal(14), Decimal("940.38"), Decimal("1007.55")),
          "14 versus 15 shares arithmetic holds before fees under the later sample budget")

    manifest = previous_control["target"]["manifest_sha256"]
    common = [sys.executable, "-B", str(P2), "--manifest-sha256", manifest, "--batch", "SCORES-A"]
    rejected_args = [*common, "--card", "/dev/stdin"]
    rejected = subprocess.run(rejected_args, input=json.dumps({"card": card}), text=True, capture_output=True,
                              cwd=PROJECT, timeout=20)
    check(rejected.returncode == 1 and not rejected.stdout and "ValueError: UNSUPPORTED_CARD_SCOPE" in rejected.stderr,
          "unchanged actual 02 entry refuses the 01 Zoom historical card before sizing")
    control_args = [*common, "--card", str(BASE / "01_value.json")]
    control = subprocess.run(control_args, capture_output=True, text=True, cwd=PROJECT, timeout=20)
    check(control.returncode == 0 and json.loads(control.stdout) == previous_control
          and previous_control["target"]["scope"] == "synthetic_only",
          "unchanged 02 accepted the original synthetic control, matching the prior result")
    check(alternate["status"] == "PASS_RESEARCH_TARGET_AND_03_REJECTION"
          and alternate["independent_readback"]["score_rows"] == 13655
          and feedback["status"] == "PASS" and feedback["six_unique_receipts"] is True,
          "independent existing native 02 research selection and feedback controls preserved")

    return {
        "status": "PASS_HISTORICAL_RESEARCH_NEGATIVE_01_02_GATE",
        "checks_passed": len(checks), "checks": checks,
        "raw_preopen_source_receipt": receipt["payload"],
        "first_full_09_28_indication": first_full,
        "later_budget_control": {
            "source": str(STATE.relative_to(PROJECT)), "source_sha256": database_hash,
            "config_id": example["config_id"], "active_at": positive_date, "scope": "short_term",
            "budget_usd": "1000", "gross_illustrative_price_usd": f"{gross_cap:.2f}", "test_shares": str(shares),
            "gross_14_shares_usd": f"{shares*gross_cap:.2f}",
            "gross_15_shares_usd": f"{(shares+1)*gross_cap:.2f}", "settled_cash_2023": None, "fees_2023": None,
        },
        "actual_cutoff": decision, "historical_states": historical_states,
        "feed_order_cutoffs": {"MOO": stamp(MOO), "LOO": stamp(LOO)}, "research_card": card,
        "02_production_path": {
            "negative_args": rejected_args, "negative_exit": rejected.returncode,
            "negative_message": rejected.stderr.strip().splitlines()[-1],
            "positive_args_original_synthetic_fixture": control_args, "positive_exit": control.returncode,
            "positive_scope": "synthetic_only", "positive_fixture_same_record": True,
            "historical_selection_control": str(ALT.relative_to(PROJECT)),
            "historical_feedback_control": str(FEEDBACK.relative_to(PROJECT)),
        },
        "production_eligible": False, "production_target": None, "order": None,
    }


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
