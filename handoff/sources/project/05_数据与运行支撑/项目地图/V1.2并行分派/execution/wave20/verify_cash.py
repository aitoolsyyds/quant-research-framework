"""Reproduce the adopted 2018 cash failure and validate its strategy evidence."""
from difflib import unified_diff
from fractions import Fraction
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "wave18"), str(HERE.parent / "wave19")]
from verify_risk_flow import API, CONFIG, Run, SETTINGS, body_hash, dump, file_hash, previous_tick, read, source_files
from verify_combined import EXEC, EXTRA_INPUTS, NONDEFAULT, PROJECT, exact_counts

MODULE = CONFIG / "combined_replay.py"
REFERENCE = PROJECT / EXEC / "wave19/moderator_canonical/combined_different_active_policy.log"
CAP = "6.60"
INDEPENDENT_FIRST_OPEN = """
from fractions import Fraction
import json
from domains.user_config.combined_replay import engine, source_pair
funding = {"AssetGrowth": "900.00", "Mom12m": "875.00"}
packets, _, _ = source_pair()
positions, prices = {}, {}
for name, packet in packets.items():
    packet["config"]["starting_cash"] = funding[name]
    opening = engine.events_for(packet)[1]
    for fill in opening["fills"]:
        assert fill["side"] == "buy"
        key = fill["security_id"]
        positions.setdefault(key, {})[name] = Fraction(fill["quantity"])
        price = Fraction(opening["price_grid"][key])
        assert prices.setdefault(key, price) == price

def allocate(total, weights):
    ideal = {name: total * qty / sum(weights.values()) for name, qty in weights.items()}
    cents = {name: int(value) for name, value in ideal.items()}
    priority = sorted(cents, key=lambda name: (-(ideal[name] - cents[name]), name))
    for name in priority[:total - sum(cents.values())]:
        cents[name] += 1
    return cents

cash = {name: int(Fraction(seed) * 100) for name, seed in funding.items()}
for key, weights in positions.items():
    notional = int(sum(weights.values()) * prices[key] * 100 + Fraction(1, 2))
    fee = int(Fraction(notional, 1000) + Fraction(1, 2))
    for distribution in (allocate(notional, weights), allocate(fee, weights)):
        for name, cents in distribution.items():
            cash[name] -= cents
print(json.dumps({"strategy_cash_cents": cash, "combined_cash_cents": sum(cash.values()),
                  "same_direction_shared_orders": sum(len(moves) > 1 for moves in positions.values())}))
"""


def build_patch():
    before = (HERE / "baseline/combined_replay.py").read_text().splitlines(keepends=True)
    after = (HERE / "candidate/combined_replay.py").read_text().splitlines(keepends=True)
    (HERE / "03_strategy_cash_refusal.patch").write_text("".join(unified_diff(before, after, f"a/{MODULE}", f"b/{MODULE}")))


def tests(out):
    out.mkdir()
    run = Run(out)
    inputs = {path: file_hash(PROJECT / path) for path in dict.fromkeys([*source_files(), *EXTRA_INPUTS])}
    for path in inputs:
        mirror = run.mirror / path
        mirror.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(PROJECT / path, mirror)
    check = run.check
    check("review baseline is the adopted current combined source",
          file_hash(HERE / "baseline/combined_replay.py") == inputs[MODULE])
    baseline = read(REFERENCE)
    reference_seal = file_hash(REFERENCE)

    def start(label, policy, *, funding=("900.00", "875.00"), expected=2):
        return run.cmd(label, [sys.executable, "-B", "-m", "domains.user_config.combined_replay",
                              "--policy-db", run.db, "start", "--window", "2018-03-to-06",
                              "--expected-policy-id", policy["config_id"], "--assetgrowth-cash", funding[0],
                              "--mom12m-cash", funding[1], "--max-fees-usd", CAP], expected=expected)

    with run.serve("before_patch_original_portal", out / "baseline_state"):
        p = run.activate("original_same_adverse_allocation", NONDEFAULT, scope="combined")
        before = file_hash(run.db)
        original = start("before_patch_negative_cash", p)
        check("reproduced exact controller cash refusal without persisted evidence or native rows",
              original == baseline == {"status": "rejected", "reason": "NEGATIVE_CASH_UNSUPPORTED"}
              and file_hash(run.db) == before and not any(exact_counts(run.db).values()))

    patch = HERE / "03_strategy_cash_refusal.patch"
    run.cmd("patch_cash_only", ["patch", "-p1", "-f", "-i", patch], cwd=run.mirror, is_json=False)
    check("candidate patch applies to the single combined module",
          file_hash(run.mirror / MODULE) == file_hash(HERE / "candidate/combined_replay.py") and
          all(file_hash(run.mirror / path) == digest for path,digest in inputs.items() if path != MODULE))
    state = out / "state"
    route = API + "/replay-denial"
    with run.serve("with_cash_candidate_original_portal", state):
        strict = run.activate("combined_real_shortfall_policy", NONDEFAULT, scope="combined")
        result = start("strategy_cash_negative", strict)
        decision, fields = result["decision"], result["evidence"]
        check("strategy refusal retains the original code and binds the exact active configuration",
              result["reason"] == baseline["reason"] and decision["evidence"]["details"] == fields
              and decision["policy_id"] == strict["config_id"] and decision["policy_sha256"] == body_hash(strict)
              and decision["research_packet"]["cash_by_strategy"] == {"AssetGrowth": "900.00", "Mom12m": "875.00"}
              and decision["execution_permitted"] is False)
        check("strategy shortfall receipt was written with no account or native ledger",
              exact_counts(run.db) == {"portfolio_runs": 0, "portfolio_events": 0, "replay_admissions": 0,
                                       "replay_review_evidence": 0, "combined_runs": 0, "risk_denials": 1})
        shortfalls = fields["strategy_shortfalls"]
        independent = run.cmd("independent_fraction_recount_first_open",
                              [sys.executable, "-B", "-c", INDEPENDENT_FIRST_OPEN])
        check("cash receipt identifies strategy at a real synchronized 2018 opening and conserves signed cents",
              fields["seq"] == 1 and fields["kind"] == "rebalance" and fields["as_of"] == "2018-03-01T14:30:00+00:00"
              and shortfalls == [{"strategy": "AssetGrowth", "prior_cash_usd": "900.00", "batch_cash_change_usd": "-900.01",
                                  "observed_cash_usd": "-0.01", "minimum_cash_usd": "0.00"}]
              and independent["strategy_cash_cents"] == {"AssetGrowth": -1, "Mom12m": 0}
              and independent["same_direction_shared_orders"] == 1
              and Fraction(fields["combined_cash_usd"]) * 100 == independent["combined_cash_cents"] == -1)
        retained = file_hash(run.db)
        check("cash refusal retry is idempotent and leaves database bytes unchanged",
              start("same_cash_refusal_replayed", strict) == result and retained == file_hash(run.db))
        query = {"strategy": "combined", "decision_id": decision["decision_id"], "at": decision["recorded_at"]}
        check("original Portal can read the exact strategy cash receipt",
              run.request("new_risk_evidence_exact_first_time", route, query=query)["decision"] == decision)
        run.request("no_cash_evidence_before_record", route, expected=404,
                    query={**query, "at": previous_tick(decision["recorded_at"])})
        acceptable = start("corrected_allocation_admits", strict, funding=("875.00", "900.00"), expected=0)["admission"]
        check("same policy and total cash still admit the original successful allocation",
              acceptable["book"]["events"][-1]["account"]["nav"] == "1797.83"
              and acceptable["book"]["events"][-1]["account"]["fees"] == "6.39")
        single = run.activate("unchanged_single_strategy", SETTINGS)
        single_result = run.native("unchanged_single_native_path", "start", "--capital", "1000.00",
                                   pinned=single)["admission"]
        check("single-strategy audit uses original native result", single_result["risk_audit"]["observations"] == 8)
        hold = run.activate("cash_pause_review_policy", {**NONDEFAULT, "limit_action": "pause_and_review"}, scope="combined")
        paused = start("strategy_cash_manually_held", hold)
        check("active pause action retains strategy evidence with zero new execution",
              paused["reason"] == "MANUAL_REVIEW_REQUIRED" and paused["review"]["evidence"]["details"] == fields
              and paused["review"]["execution_permitted"] is False and exact_counts(run.db) ==
              {"portfolio_runs": 3, "portfolio_events": 24, "replay_admissions": 1, "replay_review_evidence": 1,
               "combined_runs": 1, "risk_denials": 1})
    with run.serve("cash_portal_process_reopen", state):
        check("reopen preserves prior strategy cash receipt",
              run.request("reopened_cash_evidence", route, query=query)["decision"] == decision)
    check("original project inputs and adopted failure log unchanged",
          all(file_hash(PROJECT / path) == digest for path,digest in inputs.items()) and file_hash(REFERENCE) == reference_seal)
    dump(out / "verification.json", {"status": "PASS", "checks": run.checks, "commands": run.evidence, "http": run.http,
                                     "cash_refusal": result, "cash_hold": paused, "independent_first_open": independent,
                                     "input_seals": {str(PROJECT / path): digest for path,digest in inputs.items()} |
                                                    {str(REFERENCE): reference_seal}})
    print(f"PASS {len(run.checks)} checks, {len(run.evidence)} subprocesses, {len(run.http)} local HTTP")


if __name__ == "__main__":
    if sys.argv[1] == "--build-patch":
        build_patch()
    else:
        target = (HERE / sys.argv[1]).resolve()
        assert target.parent == HERE
        tests(target)
