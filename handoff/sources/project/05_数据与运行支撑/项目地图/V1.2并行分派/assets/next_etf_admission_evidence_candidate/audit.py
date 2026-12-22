"""Reopen real SPY research and probe only the original local 02–04 ETF gates."""
from argparse import ArgumentParser
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from hashlib import file_digest
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
LANES = HERE.parents[1]
PORTAL = ROOT / "05_数据与运行支撑/Investment_OS_2.0"
W16 = LANES / "assets/wave16/moderator_independent_candidate"
CANDIDATE = LANES / "assets/wave12/moderator_recheck_1418/same_cut_evidence.json"
CASE_AT = "2023-08-22T13:29:29.500000000Z"
PINS = {
    HERE / "RAW_XNAS_READBACK.json": "1ad45d5e4ecd9395074367910cba43157156815aa859f6e155a1c4d3058d0942",
    LANES / "assets/wave11/spy_timed_record.json": "1ad45d5e4ecd9395074367910cba43157156815aa859f6e155a1c4d3058d0942",
    CANDIDATE: "1a1c1f7c056ac11202c3941e26b61708dfa34a8757836a06a3dc24ae4bacd56c",
    LANES / "assets/wave9/moderator_canonical_portal/register_spy-etf.json":
        "d9f5892f2978091b161fa3801ac0f675cafd0bd73d08d36cd057e63e11b1be76",
    LANES / "research/wave31/moderator_canonical/report_summary.json":
        "c98aaf648d1733f51420944a8fc06148d188563ed07c288141439b1f17498d44",
    LANES / "research/wave2/run/etf_for_03.json": "de8fcf03828bae6941a415cdceb04c45ccaf2c88baa1c40145430d5c52c34160",
    LANES / "research/wave31/ETF_CLOSE_REVIEW.json": "8d4323c8dd5c8de342f5540c04b7c31441f9275f3c5646734304bb0c4dfad679",
    LANES / "assets/wave2/moderator_canonical_dividend/etf.sqlite3":
        "daac09f805a28da9c5702ccafe260d816ddd6c3d11660c2dccdf586411f10aa6",
    PORTAL / "domains/user_config/etf_research.py": "52436639d2cfc60281898aa2f7d83a07fc48b5affb5e1739618d7d3fb3e0a170",
    PORTAL / "domains/user_config/etf_research_packets.json": "d4f007dc18396b9ec8fc0072b2ed370307c4802281b86059139bf0793aebca44",
    PORTAL / "domains/user_config/replay.py": "fcc10471e60d4aa39df2c3d643875cc5ecdf8868b31c06f67192282bde79dffe",
    PORTAL / "domains/user_config/store.py": "08984670828437c6a50064044e27414d4afc7716f004eae20ff7e935de7b007e",
    PORTAL / "domains/historical_performance/asset_research.py": "fa73f79718f7b5e6ad82916fcc419831d3c637502d239ab8e1e1bb3c9e58c900",
    PORTAL / "domains/historical_performance/admitted.py": "5eaf7757c8796705e4234787f5f167a7e005d1936202759ec55ca96174a3143b",
}
PROBE_SCRIPT = """
from copy import deepcopy
from decimal import Decimal
import json
from pathlib import Path
import sys
from domains.user_config import etf_research as native
from domains.user_config.store import SimulationPolicies

source = json.loads(Path(sys.argv[1]).read_bytes())
repo = Path(sys.argv[2])
state = SimulationPolicies(Path(sys.argv[3])).state("etf", sys.argv[4])
checks = {}
def deny(label, reason, callback):
    try:
        callback()
    except ValueError as error:
        assert getattr(error, "reason", str(error)) == reason, (label, str(error))
    else:
        raise AssertionError((label, "unexpectedly accepted"))
    checks[label] = reason

timed = source["market"]
case_at = source["historical_decision_probe_at"]
def received(label, observed, receipt, intended_cutoff, reason):
    row = {"source_version":label, "observed_at":observed, "received_at":receipt}
    deny(label, reason, lambda: native.known(row, intended_cutoff, label, reason))

quote = timed["vendor_preopen"]["best_among_tracked_only"]["sell"]["added"]
received("historical_tracked_quote_against_actual_project_clock", quote["exchange_event_at"],
         timed["project_archive_received_at"], case_at, "ETF_QUOTE_NOT_RECEIVED")
received("post_cutoff_cross_against_actual_project_clock", timed["post_cutoff_opening_cross"]["exchange_event_utc"],
         timed["project_opening_prefix_received_at"], case_at, "ETF_QUOTE_NOT_RECEIVED")
received("scheduled_close_against_fund_archive_clock", source["valuation"]["scheduled_close_at"],
         source["source_receipts"]["funds"]["received_at"], source["valuation"]["scheduled_close_at"],
         "ETF_VALUATION_NOT_RECEIVED")

# Numerical controls reuse already-approved isolation fixtures. No native approval or
# runtime account is created here. The intake clocks above come from the real package.
fixture = repo / "assets/wave16/moderator_independent_candidate"
test_outputs = {}
for name in ("one-period", "three-periods"):
    book = json.loads((fixture / (name + "_03.json")).read_bytes())["book"]
    provenance = deepcopy(book["config"]["portal_policy"]["research_packet"])
    receipt = provenance["etf_evidence"]
    packet = fixture / "mirror" / receipt["path"].replace("_evidence.json", "_packet.json")
    archive = fixture / "mirror" / receipt["path"]
    receipt["path"] = str(archive.relative_to(native.replay.PROJECT))
    body = json.loads(packet.read_bytes())
    native.validate_fills(body, book["events"], provenance)
    first = next(row for row in book["events"] if row.get("fills"))
    target = {**first, "fills":[dict(first["fills"][0])]}
    quote = next(row for row in json.loads(archive.read_bytes())["quotes"]
                 if row["security_id"] == target["fills"][0]["security_id"]
                 and native.utc(row["execution_at"]) == native.utc(target["as_of"]))
    fill = target["fills"][0]
    side = "ask" if fill["side"] == "buy" else "bid"
    fill["quantity"] = str(Decimal(quote[side+"_shares"]) + 1)
    fill["notional"] = str(native.engine.dollars(Decimal(quote[side]) * Decimal(fill["quantity"])))
    deny(name+"_oversize_returns_gate_instead_of_stock_partial_fill","ETF_QUOTE_SIZE_EXCEEDED",
         lambda: native.validate_fills(body, [target], provenance))
    test_outputs[name] = {"source_run_id":book["run_id"],"events":len(book["events"]),
                          "original_engine_matching":book["config"]["matching"], "fixture_only":True}
review = json.loads((repo / "research/wave31/ETF_CLOSE_REVIEW.json").read_bytes())
old_book = native.engine.load_book(native.replay.PROJECT / review["sqlite"]["path"], review["source_run_id"])
postings = [{"event_upper_seq":event["event_upper_seq"],"as_of":event["as_of"],"positions":event["positions"],
             **entry} for event in old_book["events"] for entry in event.get("dividend_postings", [])]
assert [row["stage"] for row in postings] == ["accrue", "pay"]
print(json.dumps({"native_evidence_results":checks, "existing_isolation_controls":test_outputs,
                  "native_spy_dividend_postings":postings,
                  "policy_state":{"effective_status":state["effective_status"],
                                  "effective_version":bool(state["effective"]),
                                  "draft_present":bool(state["draft"]),
                                  "versions":len(state["versions"])}}))
"""


def check(ok, note):
    if not ok:
        raise ValueError(note)


def ref(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def clock(value):
    return datetime.fromisoformat(value)


def revalue(raw, evidence, previews, postings):
    before = raw["cuts"]["cut_092929500_et"]
    orders = before["best_among_tracked_only"]
    cut = int(before["cutoff_at"].split(".")[1].rstrip("Z"))
    check(cut == 500000000, "unexpected observation cutoff")
    opening_ns = 1692711000000000000
    cross = raw["post_cutoff_opening_cross"]
    check(evidence["historical_decision_probe_at"] == CASE_AT and raw["venue"] == "XNAS"
          and raw["separate_etf_identity"]["listing_mic"] == "ARCX"
          and raw["execution_eligible"] is False and raw["is_full_book_or_nbbo"] is False, "source or venue changed")
    declines = {}
    for name, order in orders.items():
        withdrawal = order["first_subsequent_change"]
        check(withdrawal["message_type"] == "D" and order["added"]["vendor_receive_ns"] < opening_ns - 30_500_000_000
              < withdrawal["event_ns"] < opening_ns and withdrawal["vendor_receive_ns"] < opening_ns, "event timing mismatch")
        declines[name] = {"price":order["price_usd"],"displayed_size":order["remaining_shares"],
                          "vendor_received_cancel_utc":withdrawal["vendor_receive_at"],
                          "event_cancel_lead_to_open_ns":opening_ns-withdrawal["event_ns"]}
    check(cross["exchange_event_unix_ns"] > opening_ns and cross["cross_type"] == "O" and cross["matched_shares"] == 172
          and evidence["market"]["post_cutoff_opening_cross"] == cross, "opening cross changed")
    fund = read(LANES/"research/wave2/run/etf_for_03.json")["corporate_actions"][0]
    per_share = Decimal(fund["cash_per_share_usd"])
    accounting = {}
    for key, report in previews.items():
        old, new = report["checkpoints"][-2:]
        check(Decimal(new["receivable_exact"]) == 0, "receivable was not removed at research settlement")
        eligible = 234 if key == "spy-etf" else Decimal(postings[0]["entitlement_units"])
        exact = Decimal(old["receivable_exact"])
        paid = Decimal(new["available_cash"]) - Decimal(old["available_cash"])
        check(exact == eligible*per_share and paid == exact.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
              "cash payout differs from issuer amount and native old holdings")
        accounting[key] = {"per_share_usd":str(per_share),"eligible_shares":str(eligible),"receivable_prior_usd":str(exact),
                           "pay_check_cash_delta_usd":str(paid),"pre_pay_kind":old["kind"],"pay_kind":new["kind"],
                           "pay_checkpoint":new["event_upper_seq"],"actual_broker_cash_posting_at":None}
    close_book = accounting["spy-etf-close-20210730"]
    payment_units = Decimal(previews["spy-etf-close-20210730"]["checkpoints"][-1]["position_quantity"])
    check(Decimal(postings[1]["cash_credit"]) == Decimal(close_book["pay_check_cash_delta_usd"])
          and payment_units != Decimal(close_book["eligible_shares"]), "dividend entitlement was recomputed from payment-day shares")
    close_book["payment_day_held_shares"] = str(payment_units)
    close_book["would_erroneously_pay_using_payment_day_shares_usd"] = str(
        (payment_units * per_share).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
    return {"primary_listing_mic":"ARCX","opening_cross_venue":"XNAS","quote_at_historical_probe":declines,
            "opening_cross":cross,"after_scheduled_open_ns":cross["exchange_event_unix_ns"]-opening_ns,
            "raw_source_scope":raw["scope"],"capture_contains_complete_nbbo":False,
            "historic_project_first_quote_receipt":None,"receipt_archives":evidence["source_receipts"],
            "first_local_actual_project_preopen_archive_receipt":raw["archive_received_in_2026"],
            "first_local_actual_project_cross_archive_receipt":raw["opening_archive_received_in_2026"],
            "licensed_underlying_valuation_only":evidence["valuation"],"cash_distribution_readback":accounting,
            "issuer_pay_date":fund["us_pay_date"],"issuer_first_public_exact":fund["first_public_at"]}


def native(review_at):
    source = PORTAL / "local/policies.sqlite3"
    policy_digest = ref(source)
    logs, previews = [], {}
    registry = read(PORTAL / "domains/user_config/etf_research_packets.json")
    check(registry["packets"] == {}, "a newly registered actual packet requires fresh project work")

    def call(name, args, exit_code=0, result=None, cwd=PORTAL):
        argv = list(map(str,args))
        proc = subprocess.run([sys.executable,"-B",*argv],cwd=cwd,capture_output=True,text=True,timeout=65)
        check(proc.returncode == exit_code,(name,proc.stdout,proc.stderr,proc.returncode))
        body = json.loads(proc.stdout)
        observed = body.get("reason",body.get("status"))
        if result:
            check(observed == result,(name,observed))
        logs.append({"probe":name,"exit":exit_code,"status":observed})
        return body

    with TemporaryDirectory(dir=HERE,prefix="private-etf-") as folder:
        private = Path(folder)
        policies = private / "policies.sqlite3"
        with closing(sqlite3.connect(source.as_uri()+"?mode=ro",uri=True)) as prod, closing(sqlite3.connect(policies)) as clone:
            prod.backup(clone)
        initial = ref(policies)
        standard = ("-m","domains.user_config.replay","--policy-db",policies,"start")
        original_04 = ("-m","domains.historical_performance.admitted","--state-dir",private)
        preview = ("-m","domains.historical_performance.asset_research","--state-dir",private)
        sample = read(CANDIDATE)
        last = call("current_02_2023_etf_historical_cut", (LANES/"selection/selection.py",
            "--etf-research-case","spy-etf-mom12m-202307-historical","--as-of",CASE_AT),
            2,"ETF_HISTORICAL_ADMISSION_UNPROVEN",ROOT)
        check(last.get("analysis_target") is None and last.get("order_target") is None, "02 manufactured a target")
        call("current_03_actual_spy_dedicated_etf_gate",(*standard,"--policy-scope","etf","--packet",CANDIDATE,
            "--packet-sha256",ref(CANDIDATE)),2,"ETF_HISTORICAL_PACKET_NOT_APPROVED")
        call("current_03_actual_spy_stock_gate",(*standard,"--policy-scope","value","--packet",CANDIDATE,
            "--packet-sha256",ref(CANDIDATE)),2,"HISTORICAL_PACKET_NOT_APPROVED")
        call("current_04_actual_spy_formal_publish",(*original_04,"publish","--source-run-id",ref(CANDIDATE),
            "--event-upper-seq","0","--experiment-id","spy-20230822","--policy-scope","etf"),
            2,"ADMITTED_RUN_UNKNOWN")
        native_probes = call("original_etf_evidence_and_policy_checks",("-c",PROBE_SCRIPT,CANDIDATE,LANES,
                             policies,review_at))
        for case, reference in (
            ("spy-etf",LANES/"assets/wave9/moderator_canonical_portal/register_spy-etf.json"),
            ("spy-etf-close-20210730",LANES/"research/wave31/moderator_canonical/report_summary.json"),
        ):
            fresh = call(case+"_publish_research_preview",(*preview,"publish-preview","--case",case))
            stored = fresh["data"]
            check(stored == read(reference)["data"], (case,"research content differs"))
            visible = clock(fresh["available_at"])
            before = (visible - timedelta(microseconds=1)).isoformat()
            call(case+"_view_before_project_registration",(*preview,"read","--case",case,"--decision-at",before),
                 result="not_yet_available")
            reopened = call(case+"_view_at_project_registration",
                (*preview,"read","--case",case,"--decision-at",fresh["available_at"]),result="available")
            check(reopened["data"] == stored, (case,"preview reopen differed"))
            previews[case] = stored

        check(ref(policies) == initial and ref(source) == policy_digest and sorted(x.name for x in private.glob("*.sqlite3"))
              == ["asset_research_preview.sqlite3","policies.sqlite3"], "formal source or private official state changed")
        check(sample["native_02_target"] is None and native_probes["policy_state"]["effective_status"] == "missing",
              "review benchmark differs from known approval state")

    return {"probes":logs,"native_lower_level":native_probes,"formal_registry_rows":0,
            "actual_project_portal_policy_store_sha256":policy_digest,
            "official_02_targets_added":0,"official_03_admissions_added":0,"official_04_reports_added":0}, previews


def main(mode):
    for path, expected in PINS.items():
        check(ref(path) == expected, f"pinned source changed: {path.name}")
    output = HERE/"RESULT.json"
    audit_clock = datetime.now(timezone.utc).isoformat() if mode == "stage" else read(output)["read_only_policy_check_at"]
    result, previews = native(audit_clock)
    evidence = read(CANDIDATE)
    payload = {"state":"SPY_RAW_EVIDENCE_REPRODUCED_NO_FORMAL_ETF_ADMISSION",
               "candidate":evidence["instrument"],"historical_decision_cut":CASE_AT,
               "read_only_policy_check_at":audit_clock,
               "market_and_accounting":revalue(read(HERE/"RAW_XNAS_READBACK.json"),evidence,previews,
                                                 result["native_lower_level"]["native_spy_dividend_postings"]),
               "native":result,"research_previews":previews,
               "source_sha256":{str(path.relative_to(ROOT)):sha for path,sha in PINS.items()},
               "formal_missing":["Native approval for the exact ETF account, universe, policy, funding, capital, fees, share increment and venues",
                 "Original project first receipt of effective ETF membership, score and exact pre-trade ETF target by the historical cut",
                 "Permitted execution-grade quote, route and capacity with timely first project receipt and valid at the fill cut",
                 "Admitted ETF open and close mark receipts, applicable corporate-action coverage, and 03 actual admitted ledger",
                 "04 matching presentation of real admitted ledger and proof of cash credit when claiming actual settlement"]}
    if mode == "stage":
        output.write_text(json.dumps(payload,ensure_ascii=False,indent=2)+"\n")
    check(read(output) == payload, "repeat evidence differs")
    print(payload["state"],len(result["probes"]),len(result["native_lower_level"]["native_evidence_results"]),ref(output))


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=("stage","verify"))
    main(parser.parse_args().mode)
