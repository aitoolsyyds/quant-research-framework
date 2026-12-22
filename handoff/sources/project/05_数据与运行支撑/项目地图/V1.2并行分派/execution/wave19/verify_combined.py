"""Exercise the managed policy, 03 candidate, and existing 04 with real licensed packets."""
from collections import defaultdict
from contextlib import closing
from decimal import Decimal
from difflib import unified_diff
import json
from pathlib import Path
import shutil
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave18"))
from verify_risk_flow import (API, CONFIG, CONTROL, LANES, PROJECT, Run, SETTINGS, body_hash,
                              dump, file_hash, previous_tick, read, source_files)

EXEC = LANES / "execution"
WAVE5 = EXEC / "wave5"
WAVE6 = EXEC / "wave6"
ENTRY = CONFIG / "combined_replay.py"
PAIRS = [WAVE5 / f"coverage/{name}_packet.json" for name in ("Mom12m", "AssetGrowth")]
BENCHMARK = WAVE6 / "published/benchmark_evidence.json"
REFERENCE_BOOK = WAVE5 / "actual/combined_book.json"
REFERENCE_REPORT = WAVE6 / "published/published_04_report.json"
EXTRA_INPUTS = [
    *PAIRS, CONTROL / "2018_真实反向订单净额验收.json", BENCHMARK,
    EXEC / "wave4/historical_netting.py", REFERENCE_BOOK, REFERENCE_REPORT,
]
NAME = "2018-03-to-06"
NORMAL = {**SETTINGS, "budget": "2000", "max_positions": 20, "max_order_qty": "350",
          "risk_preference": "2018 combined historical check"}
NONDEFAULT = {**NORMAL, "budget": "1850", "max_order_qty": "280", "max_gross_exposure_pct": "100",
              "max_position_pct": "15", "max_drawdown_pct": "20"}


def exact_counts(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as conn:
        kinds = dict(conn.execute("SELECT kind,count(*) FROM portal_records GROUP BY kind"))
        tables = {name for name, in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        return {**{name: conn.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0] if name in tables else 0
                   for name in ("portfolio_runs", "portfolio_events", "replay_admissions", "replay_review_evidence")},
                "combined_runs": kinds.get("combined_2018_admission", 0), "risk_denials": kinds.get("replay_risk_denial", 0)}


def independent_sums(book):
    available = Decimal(0)
    external = internal = baseline = 0
    for event in book["events"]:
        dimensions = {"cash": Decimal(0), "fees": Decimal(0), "nav": Decimal(0)}
        positions = defaultdict(Decimal)
        for leg in event["strategies"].values():
            value = leg["net_modeled"]
            assert Decimal(value["cash"]) >= 0
            for key in dimensions:
                dimensions[key] += Decimal(value[key])
            for security, qty in value["positions"].items():
                positions[security] += Decimal(qty)
        account = event["account"]
        assert {field: Decimal(account[field]) for field in dimensions} == dimensions
        assert {key: Decimal(val) for key, val in account["positions"].items()} == positions
        valuation = sum(qty * Decimal(event["marks"][security]) for security, qty in positions.items())
        assert Decimal(account["nav"]) == valuation + dimensions["cash"]
        baseline += event["native_fill_count"]
        for fill in event["modeled_external_fills"]:
            external += 1
            assert sum(Decimal(row["quantity"]) for row in fill["strategies"].values()) == abs(Decimal(fill["signed_quantity"]))
            for key in ("fee", "notional"):
                assert sum(Decimal(row[key]) for row in fill["strategies"].values()) == Decimal(fill[key])
            available += Decimal(fill["fee"])
        for transfer in event["modeled_internal_transfers"]:
            internal += 1
            assert Decimal(transfer["fee"]) == 0 and transfer["buyer"] != transfer["seller"]
    assert available == Decimal(book["events"][-1]["account"]["fees"])
    return {"native": baseline, "external": external, "internal": internal, "fee": str(available),
            "nav": book["events"][-1]["account"]["nav"], "conserved_snapshots": len(book["events"])}


def actual(args):
    target = HERE / (args[0] if args else "verification")
    assert target.parent == HERE
    target.mkdir()
    mirror = Run(target)
    sources = {str(path): file_hash(PROJECT / path) for path in dict.fromkeys([*source_files(), *EXTRA_INPUTS])}
    for path in sources:
        destination = mirror.mirror / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(PROJECT / path, destination)
    last = PROJECT / ENTRY
    mirror.check("official 03 has no managed combined pair entry at review", not last.exists())
    patch = HERE / "03_combined_replay.patch"
    mirror.cmd("apply_only_new_combined_entry", ["patch", "-p1", "-f", "-i", patch],
               cwd=mirror.mirror, is_json=False)
    mirror.check("only new 03 module bytes in patched source", file_hash(mirror.mirror / ENTRY) ==
                 file_hash(HERE / "combined_replay.py") and
                 all(file_hash(mirror.mirror / path) == digest for path, digest in sources.items()))
    env = target / "state"
    sealed = read(PROJECT / REFERENCE_REPORT)
    base_reference = read(PROJECT / REFERENCE_BOOK)
    check = mirror.check

    def combined(label, operation, *args, expected=0):
        return mirror.cmd(label, [sys.executable, "-B", "-m", "domains.user_config.combined_replay",
                                  "--policy-db", mirror.db, operation, *args], expected=expected)

    def start(label, policy, *, cash_a="1000.00", cash_m="1000.00", fee="8", expected=0):
        return combined(label, "start", "--window", NAME, "--expected-policy-id", policy["config_id"],
                        "--assetgrowth-cash", cash_a, "--mom12m-cash", cash_m, "--max-fees-usd", fee, expected=expected)

    with mirror.serve("original_portal_first", env):
        for path in PAIRS:
            verdict = mirror.cmd("original_single_refuses_2018_" + path.stem,
                                 [sys.executable, "-B", "-m", "domains.user_config.replay", "--policy-db", mirror.db,
                                  "start", "--policy-scope", "combined", "--packet", mirror.mirror / path,
                                  "--packet-sha256", sources[str(path)]], expected=2)
            check("existing single-strategy catalog still rejects " + path.stem,
                  verdict["reason"] == "HISTORICAL_PACKET_NOT_APPROVED")
        empty_before = exact_counts(mirror.db)
        absent = start("combined_without_active_version", {"config_id": "no-policy"}, expected=2)
        check("no automatic admission without a current combined policy",
              absent["reason"] == "POLICY_NOT_AVAILABLE" and absent["evidence"]["policy_status"] == "missing"
              and exact_counts(mirror.db) == empty_before)
        base_policy = mirror.activate("baseline_combined", NORMAL, scope="combined")
        packet_copy = mirror.mirror / PAIRS[0]
        original = packet_copy.read_bytes()
        try:
            packet_copy.write_bytes(original + b"\n")
            altered = start("unpinned_pair_bytes_refused", base_policy, expected=2)
        finally:
            packet_copy.write_bytes(original)
        check("combined entry refuses changed package bytes before any ledger or rejection evidence writes",
              altered["reason"] == "COMBINED_RESEARCH_SOURCE_CHANGED" and exact_counts(mirror.db) == empty_before)
        budget = start("combined_exceeds_budget", base_policy, cash_a="1001.00", expected=2)
        check("out-of-budget capital rejected before any admission or risk rows",
              budget["reason"] == "BUDGET_EXCEEDED" and exact_counts(mirror.db) == empty_before)

        fee_fail = start("fee_cap_below_actual", base_policy, fee="7.17", expected=2)
        denial = fee_fail["decision"]
        count = exact_counts(mirror.db)
        check("external fee cap blocks aggregate and both legs before any native rows",
              fee_fail["reason"] == "COMBINED_FEE_LIMIT_EXCEEDED" and fee_fail["evidence"] ==
              {"seq": 7, "observed": "7.18", "limit": "7.17"} and
              count == {**empty_before, "risk_denials": 1})
        digest = file_hash(mirror.db)
        check("same exact fee refusal returns same denial and unchanged database",
              start("fee_refusal_retry", base_policy, fee="7.17", expected=2) == fee_fail and
              digest == file_hash(mirror.db))
        risk_url = API + "/replay-denial"
        reply = mirror.request("existing_portal_reads_fee_risk", risk_url,
                               query={"strategy": "combined", "decision_id": denial["decision_id"], "at": denial["recorded_at"]})
        check("same original Portal risk API reads current combined config binding", reply["decision"] == denial)
        mirror.request("fee_risk_before_available", risk_url, expected=404,
                       query={"strategy": "combined", "decision_id": denial["decision_id"],
                              "at": previous_tick(denial["recorded_at"])})
        check("rejected candidate has no publishable 04 source",
              combined("blocked_publish", "publish", "--run-id", denial["candidate_id"], expected=2)["reason"]
              == "COMBINED_ADMISSION_UNKNOWN"
              and not (env / "combined_2018_history.sqlite3").exists())

        base = start("baseline_exact_fee_cap", base_policy, fee="7.18")["admission"]
        base_id = base["run_id"]
        metrics = independent_sums(base["book"])
        check("independent baseline reconciles the required historical outcomes", metrics ==
              {"native": 96, "external": 93, "internal": 2, "fee": "7.18", "nav": "2021.52", "conserved_snapshots": 8})
        check("matching baseline uses original account values and original matched directions exactly",
              all(row["account"] == old["account"] and row["overlaps"] == old["overlaps"]
                  for row, old in zip(base["book"]["events"], base_reference["events"], strict=True)))
        check("risk checked native modeled transfers as well as external merged fills",
              base["risk"]["checked_external_fills"] == 93 and base["risk"]["checked_internal_transfers"] == 2
              and base["risk"]["max_positions"] == 20 and base["risk"]["observations"] == 8)
        check("standard read reopens both committed 03 legs and rebuilt aggregate",
              combined("read_base", "read", "--run-id", base_id) == base)
        digest = file_hash(mirror.db)
        replayed = start("base_retry", base_policy, fee="7.18")
        check("same accepted request replays original admission and writes no bytes",
              replayed["replayed"] is True and replayed["admission"] == base and digest == file_hash(mirror.db))
        baseline_04 = combined("publish_base_through_original_04", "publish", "--run-id", base_id)
        report = baseline_04["history"]["performance"]
        check("native 04 report matches old 2018 outcomes and benchmark exactly",
              all(report[key] == sealed[key] for key in ("closing_nav", "opening_nav", "fees", "net_return_pct",
                                                        "valuation_as_of", "max_drawdown_pct", "benchmarks"))
              and baseline_04["source_binding"]["policy_id"] == base_policy["config_id"]
              and report["source_ledger_id"] == base["book"]["events"][-1]["ledger_id"])

        hold = mirror.activate("combined_hold_positions_19", {**NORMAL, "max_positions": 19,
                                                                "limit_action": "pause_and_review"}, scope="combined")
        held = start("limit_combined_union_without_new_native_rows", hold, expected=2)
        hold_count = exact_counts(mirror.db)
        check("each native strategy has at most 10 positions, actual union of 20 triggers combined cap",
              held["reason"] == "MANUAL_REVIEW_REQUIRED"
              and held["review"]["evidence"]["reason"] == "OBSERVED_POSITION_LIMIT_EXCEEDED"
              and held["review"]["evidence"]["details"] == {"seq": 5, "observed": 20, "limit": 19}
              and hold_count == {**count, "portfolio_runs": 2, "portfolio_events": 16,
                                 "combined_runs": 1, "replay_review_evidence": 1})
        strict = mirror.activate("combined_strict_order", {**NORMAL, "max_order_qty": "0"}, scope="combined")
        order = start("combined_order_limit_blocks", strict, expected=2)
        check("observed modeled net order quantity can refuse before rows",
              order["reason"] == "ORDER_QUANTITY_LIMIT_EXCEEDED" and order["evidence"]["seq"] == 1
              and exact_counts(mirror.db) == {**hold_count, "risk_denials": 2})
        legal = mirror.activate("combined_non_default", NONDEFAULT, scope="combined")
        old = start("older_combined_policy_refused", base_policy, fee="7.18", expected=2)
        check("older combined exact ID refuses", old["reason"] == "POLICY_VERSION_CHANGED" and
              old["evidence"]["observed_version"] == legal["config_id"])
        result = start("nondefault_actual", legal, cash_a="875.00", cash_m="900.00", fee="6.60")["admission"]
        research = independent_sums(result["book"])
        check("non-default legal configuration reduces capital and changes results while retaining opposite paths",
              result["binding"]["cash_by_strategy"] == {"AssetGrowth": "875.00", "Mom12m": "900.00"}
              and result["binding"]["policy_sha256"] == body_hash(legal)
              and result["book"]["events"][0]["account"]["cash"] == "1775.00"
              and research["internal"] == 2 and research["external"] > 0 and research["nav"] != metrics["nav"]
              and Decimal(research["fee"]) <= Decimal("6.60"))
        published = combined("publish_nondefault_through_original_04", "publish", "--run-id", result["run_id"])
        visible = published["publication"]["feedback_available_at"]
        check("same native 04 entry reads non-default exact fee and closing net equity",
              published["history"]["performance"]["closing_nav"] == research["nav"]
              and published["history"]["performance"]["fees"] == research["fee"]
              and published["history"]["original_ledger"] == result["book"]
              and published["source_binding"]["policy_sha256"] == body_hash(legal))
        start_at = mirror.config("before_remove", scope="combined")
        withdrawn = mirror.request("withdraw_combined", API, expected=201, csrf=start_at["csrf_token"],
                                   body={"action": "withdraw", "strategy": "combined", "expected_revision": start_at["revision"],
                                         "active_id": legal["config_id"], "confirmed": True})
        disallowed = start("withdrawn_cannot_retry", legal, cash_a="875.00", cash_m="900.00", fee="6.60", expected=2)
        check("withdrawn active revision cannot start again even for old accepted request",
              disallowed["reason"] == "POLICY_NOT_AVAILABLE" and disallowed["evidence"]["policy_status"] == "withdrawn")

    with mirror.serve("original_portal_reopen", env):
        check("restarted 03 still reads committed account and legs with historical policy",
              combined("reopen_admission", "read", "--run-id", result["run_id"]) == result)
        check("original 04 publication can be replayed without changing clocks",
              combined("republish_existing_04", "publish", "--run-id", result["run_id"]) == published)
        check("original Portal retains rejected combined evidence after withdrawal",
              mirror.request("reopen_risk_evidence", risk_url, query={"strategy": "combined",
                             "decision_id": denial["decision_id"]})["decision"] == denial)
        result_counts = exact_counts(mirror.db)
        check("exact ledger counts after every rejection and replay", result_counts ==
              {"portfolio_runs": 4, "portfolio_events": 32, "replay_admissions": 0, "replay_review_evidence": 1,
               "combined_runs": 2, "risk_denials": 2})
        check("combined native database quick check and foreign keys",
              mirror.cmd("native_sqlite_integrity",
                         ["sqlite3", "-readonly", mirror.db, "PRAGMA quick_check; PRAGMA foreign_key_check;"],
                         is_json=False).strip() == "ok")
    verify_history = (
        "from domains.user_config.combined_replay import PortalHistory, Path; "
        "import json,sys; db=PortalHistory(Path(sys.argv[1])); "
        "print(json.dumps([db.feedback(sys.argv[2], moment) for moment in sys.argv[3:]]))"
    )
    receipts = mirror.cmd("original_04_reopened_feedback_clock", [sys.executable, "-B", "-c", verify_history,
                          env / "combined_2018_history.sqlite3", published["publication"]["run_id"],
                          previous_tick(visible), visible])
    check("original feedback hidden before and available at actual publish microsecond",
          receipts[0] is None and receipts[1]["available_at"] == visible
          and receipts[1]["report_id"] == published["publication"]["report_id"])
    check("every original source and report byte unchanged",
          all(file_hash(PROJECT / path) == digest for path, digest in sources.items()))
    dump(target / "verification.json", {"status": "PASS", "checks": mirror.checks, "commands": mirror.evidence,
                                         "http": mirror.http, "input_seals": sources, "baseline": metrics,
                                         "non_default": research, "counts": result_counts, "withdrawal": withdrawn})
    dump(target / "baseline_admission.json", base)
    dump(target / "nondefault_admission.json", result)
    dump(target / "baseline_publication.json", baseline_04)
    dump(target / "nondefault_publication.json", published)
    print(f"PASS {len(mirror.checks)} checks; {len(mirror.evidence)} processes; {len(mirror.http)} local HTTP")


if __name__ == "__main__":
    if sys.argv[1:] == ["--build-patch"]:
        content = (HERE / "combined_replay.py").read_text().splitlines(keepends=True)
        (HERE / "03_combined_replay.patch").write_text("".join(unified_diff([], content, "/dev/null", f"b/{ENTRY}")))
    else:
        actual(sys.argv[1:])
