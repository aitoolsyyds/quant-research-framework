"""CFBI contractual fractional receivable scenario and native same-pool report readback."""
from argparse import ArgumentParser
from copy import deepcopy
import csv
from datetime import datetime
from decimal import Decimal, localcontext
from hashlib import file_digest
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
SEL = HERE.parent
ROOT = HERE.parents[4]
sys.path[:0] = [str(SEL / folder) for folder in ("wave21", "wave31")]
import same_pool as model
from audit_spinoff import ARCHIVE, vendor_rows

MONTHS = ("202012", "202101", "202102")
SID, CHILD = "SHARADAR:124153", "SHARADAR:633041"
CUSIPS = {"CFBI": "20369M104", "AFBI": "00832E103"}
KIND = "eligible_universe_equal_weight"
PERFORMANCE = SEL.parent / "portal/performance.py"
PINS = {
    "basis": ("wave21/comparison.json", "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7"),
    "seats": ("wave21/selected_window_seats.csv", "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325"),
    "wave33": ("wave33/RESULT.json", "b0f10b44395133dcc8c64a33c8717682d3e6cd6934d5599402d22d179d53d58a"),
    "frozen_research": ("wave33/ISOLATED_BENCHMARK.json", "cf79d0a7fc31c5101c822c993330d00ef26869527f5320e48b27ee431ae77367"),
    "gaps": ("wave37/FORMAL_68_GAPS.csv", "a146635996b75e86aa5f85536784255250450522d65eb2742270286c38f6c84d"),
    "wave40": ("wave40/RESULT.json", "299ba2beddc4b454cfa13de93babc34dfc42ca10ee98ebf093ab8f41de20d5bf"),
    "wave40_packets": ("wave40/ISOLATED_04_PACKETS.json", "f07793027e66ce9ee414793149f88e28b74d5b65fe359cb489adff3225432f30"),
    "market": ("wave20/run/202012-202101-202102/market_benchmark.json", "190648cf7a11ae02ec53ac19f57c24199f09ea4e88b6504688ad0ae3b45042a4"),
    "native_04": ("../portal/performance.py", "aeff7e7c279c1f82dfcc9b066190f91abb9fff9791cb59e5e92c0a0ce2c97e90"),
}


def checked(condition, message):
    if not condition:
        raise ValueError(message)


def ref(path, expected=None):
    with path.open("rb") as stream:
        sha = file_digest(stream, "sha256").hexdigest()
    checked(expected is None or expected == sha, f"source changed {path}")
    return {"path": str(path.resolve()), "sha256": sha}


def load(path):
    return json.loads(path.read_bytes())


def rows(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def licensed():
    names = list(CUSIPS)
    identities, id_source = vendor_rows("tickers", ["ticker","permaticker","cusips","exchange","category","firstpricedate","lastpricedate"],
                                       [("ticker","in",names),("table","=","stocks")])
    market, price_source = vendor_rows("stocks", ["ticker","date","open","volume","close","closeunadj","lastupdated"],
                                     [("ticker","in",names),("date","in",["2021-01-04","2021-01-20","2021-01-21","2021-02-01"])])
    actions, act_source = vendor_rows("actions", ["ticker","date","action","contraticker","value"],
                                     [("ticker","in",names),("date",">=","2020-12-31"),("date","<=","2021-02-01")])
    idx = {r["ticker"]:r for r in identities}
    binds = {(r["ticker"],r["date"]):r for r in market}
    checked(len(idx) == 2 and {k:v["cusips"] for k,v in idx.items()} == CUSIPS
            and (idx["CFBI"]["permaticker"], idx["AFBI"]["permaticker"]) == ("124153","633041")
            and all(r["exchange"] == "NASDAQ" and r["category"] == "Domestic Common Stock" for r in identities),
            "licensed identity mismatch")
    checked(idx["CFBI"]["lastpricedate"] == "2021-01-20" and idx["AFBI"]["firstpricedate"] == "2021-01-21"
            and ("CFBI","2021-02-01") not in binds and ("AFBI","2021-01-04") not in binds,
            "licensed old/successor trading boundary mismatch")
    entry, horizon = binds["CFBI","2021-01-04"], binds["AFBI","2021-02-01"]
    checked(entry["open"] == "9.71" and Decimal(entry["volume"]) > 0
            and horizon["open"] == "10.75" and Decimal(horizon["volume"]) > 0, "licensed quote mismatch")
    cfbi = {(r["date"],r["action"],r["contraticker"],r["value"]) for r in actions if r["ticker"] == "CFBI"}
    checked(cfbi == {("2021-01-20","acquisitioncash","AFBI","10.0"),("2021-01-20","delisted","N/A","76.3"),
                     ("2021-01-20","mergerto","AFBI","76.3")}, "licensed action mismatch")
    delivery = load(ARCHIVE / "download_manifest.json")
    action_archive = next(row for row in delivery["tables"] if row["table"] == "actions")
    return {"identities": idx, "selected_daily_rows": sorted(market, key=lambda row:(row["ticker"],row["date"])),
            "actions": sorted(actions,key=lambda row:(row["ticker"],row["date"],row["action"])),
            "entry_at_frozen_positive_daily_open": entry, "successor_horizon_daily_open_context_only": horizon,
            "underlier_source_refs": {"tickers": id_source, "stocks": price_source, "actions": act_source,
                                      "action_archive_delivery": ref(ARCHIVE / "download_manifest.json"),
                                      "license": ref(ARCHIVE / "DATA_HANDOFF.md")},
            "action_archive_download_record": action_archive}


def inspect_intake(w40, public):
    sought = [r["accession"] for r in public["edgar"].values()] + ["ECA2021-6"]
    inputs = w40["checked_original_or_equivalent_intake"]["checked_registries_and_exact_accession_hits"]
    reviewed = {}
    for label, row in inputs.items():
        path = Path(row["source"]["path"])
        binding = ref(path, row["source"]["sha256"])
        text = path.read_text(errors="replace")
        hits = {}
        for name in sought:
            lines = [line for line in text.splitlines() if name in line or name.replace("-", "") in line]
            if lines:
                hits[name] = {"matched_lines": len(lines),
                              "with_2021_historical_intake_field": sum(any(token in line.lower()
                                    for token in ("first_received_at","source_received_at","received_at","actual_publication"))
                                    and ("2021-01-" in line or "2021-02-01" in line) for line in lines)}
        reviewed[label] = {"source": binding, "target_document_hits": hits}
    checked(not any(details["with_2021_historical_intake_field"] for row in reviewed.values()
                    for details in row["target_document_hits"].values()), "inspect possible historical receipt candidate")
    return {"registries_checked": reviewed, "historical_project_first_intake_at": None,
            "approved_historical_equivalent": None, "account_specific_fraction_credit": None,
            "actual_settled_cash_receipt_at": None}


def valuate(active_members, opening, ratio, cil_price):
    with localcontext() as context:
        context.prec = 48
        capital = Decimal(1000)
        cash = capital / active_members
        q = model.entry_size(opening, cash)
        cost = model.cents(q * opening)
        fees = model.cents(cost * model.RATE)
        successor = q * ratio
        checked(q > 0 and successor < 1 and fees == 0, "unexpected CIL/sizing route")
        receivable = model.cents(successor * cil_price)
        residual = cash - cost - fees
        return {"members": active_members, "slot_budget_usd": str(cash), "modeled_old_shares": str(q),
                "entry_notional_usd": str(cost), "entry_fee_usd": str(fees), "remaining_cash_usd": str(residual),
                "successor_whole_shares": 0, "successor_fraction": str(successor), "old_distribution_usd": "0.00",
                "unrounded_fraction_receivable_usd": str(successor * cil_price),
                "fraction_receivable_usd": str(receivable), "assumed_unrealized_settlement_value_usd": str(residual + receivable),
                "gross_usd_change": str(receivable - cost), "gross_return_decimal": str((receivable - cost) * active_members / capital),
                "received_broker_cash_usd": None, "formal_return": None}


def replace_one(previous, scenario, captured, label):
    candidate = deepcopy(previous)
    candidate.update(benchmark_id=f"cfbi-{label}-separate-holder-receivable",
                     source="Offline legal cash entitlement sensitivity for the virtual frozen slot; independently registered holder assumption",
                     version="cfbi-isolated-receivable-only")
    first = candidate["periods"][0]
    checked(first["member_gross_returns"][SID] is None and SID in first["eligibility"]["members"], "target must be unresolved")
    first["member_gross_returns"][SID] = scenario["gross_return_decimal"]
    first["available_at"] = captured
    checked(all(previous["periods"][0][key] == first[key] for key in ("eligibility","cost_fraction","start_at","end_at"))
            and previous["periods"][1:] == candidate["periods"][1:], "other periods or eligible rows changed")
    return candidate


def run_native(basis, market, packets, gaps):
    spec = spec_from_file_location("cfbi_native04", PERFORMANCE)
    native = module_from_spec(spec)
    spec.loader.exec_module(native)
    snapshots = {}
    for strategy, binding in basis["original_strategy_reports"].items():
        ledger = model.load_json(binding["04_input_ref"])
        reference = model.load_json(binding["report_ref"])
        formal = native.build_report(ledger, market)
        checked(formal == reference and formal["benchmarks"][KIND]["reason"] == "BENCHMARK_NOT_SUPPLIED",
                "original strategy report drift")
        strategy_results = {"original_report_id": formal["report_id"], "original_closed_nav": formal["closing_nav"],
                            "original_formal_result": formal["benchmarks"][KIND], "scenarios": {}}
        for key, packet in packets.items():
            report = native.build_report(ledger, {**market, KIND:packet})
            why = "ELIGIBILITY_NOT_POINT_IN_TIME" if key == "wave40_actual_eligibility_clock" else "ELIGIBLE_MEMBER_RETURN_MISSING"
            checked(report["benchmarks"][KIND]["reason"] == why
                    and "cumulative_net_return_pct" not in report["benchmarks"][KIND]
                    and {k for k in report if report[k] != formal[k]} <= {"benchmarks","benchmark_input_sha256","report_id"}
                    and report["benchmarks"]["market"] == formal["benchmarks"]["market"], "original 04 report rejection or isolation")
            monthly = []
            for i, period in enumerate(packet["periods"]):
                readback = native.benchmark_result(KIND,{**packet,"periods":[period]},ledger,report["valuations"][i:i+2])
                missing = sorted(k for k,v in period["member_gross_returns"].items() if v is None)
                checked(readback["reason"] == why and (why != "ELIGIBLE_MEMBER_RETURN_MISSING"
                        or readback["missing_members"] == missing), "original 04 monthly reason or IDs")
                monthly.append({"score_month":MONTHS[i],"reason":why,"unresolved_count_in_input":len(missing),
                                "cfbi_still_missing_in_input":SID in missing,"native_result":readback})
            strategy_results["scenarios"][key] = {"full_report":report, "monthly":monthly}
        for period, original in zip(strategy_results["scenarios"]["original_nulls"]["monthly"], gaps, strict=True):
            checked(period["native_result"]["missing_members"] == sorted(original), "formal missing ID set mismatch")
        snapshots[strategy] = strategy_results
    return snapshots


def main(mode):
    sources = {key:ref(SEL/path, sha) for key,(path,sha) in PINS.items()}
    reads = {key:load(Path(item["path"])) for key,item in sources.items() if key not in ("seats","gaps","native_04")}
    pub_file = HERE / "PUBLIC_READBACK.json"
    sources["public"] = ref(pub_file, "59fd00ac1872e768c941b99ee71798ff469e8e045899d5f2f9fd15a87a4e7986")
    public = load(pub_file)
    registration = reads["basis"]
    seats = rows(Path(sources["seats"]["path"]))
    formal = rows(Path(sources["gaps"]["path"]))
    gap_sets = [{p["security_id"] for p in formal if p["score_month"] == month} for month in MONTHS]
    checked(len(seats) == 7899 and len(formal) == 68 and list(map(len,gap_sets)) == [18,28,22]
            and [(p["score_month"],p["security_id"]) for p in formal] ==
                [(p["score_month"],p["security_id"]) for p in sorted(formal,key=lambda p:(p["score_month"],p["security_id"]))]
            and [g for g in formal if g["security_id"] == SID][0]["earlier_isolated_valuation_route"] == ""
            and reads["wave40"]["frozen_official_unknown_before_after"] == [68,68], "official gap baseline drift")
    seat, = [r for r in seats if r["score_month"] == "202012" and r["security_id"] == SID]
    prior, = [r for r in reads["wave33"]["per_seat"] if r["security_id"] == SID]
    checked(seat["outcome"] == "UNKNOWN_SLOT" and not seat["frozen_label_return"] and prior["formal_return"] is None
            and prior["old_identity"]["cusips"] == CUSIPS["CFBI"], "different frozen CFBI than Wave33")
    labels = model.check_ref(registration["selected_label_refs"]["202012"])
    label, = [r for r in rows(labels) if r["security_id"] == SID and r["horizon_id"] == "1m"]
    check_fields = {k:v for k,v in label.items() if "status" in k or "return" in k}
    checked(label["label_status"] == "action_unresolved" and not label["forward_return"],
            "native economic label no longer unresolved")

    cutoff, start, horizon = map(datetime.fromisoformat,(seat["decision_at"],seat["entry_at"],seat["exit_at"]))
    when = {key:datetime.fromisoformat(row["public_accepted_at_utc"]) for key,row in public["edgar"].items()}
    checked(max(when[k] for k in ("old_share_identity","old_listing","contract")) < cutoff < start
            < when["expected_ratio"] < when["completion"] < horizon < when["later_ratio_confirmation"]
            and public["nasdaq"]["cusips"] == list(CUSIPS.values())
            and public["nasdaq"]["exact_original_publication_at"] is None
            and public["historical_project_first_intake_at"] is None, "historical clocks co-mingled")
    share_ratio = Decimal(public["nasdaq"]["ratio"])
    fixed_price = Decimal("10.00")
    market = licensed()
    opening = Decimal(market["entry_at_frozen_positive_daily_open"]["open"])
    checked(opening == Decimal(seat["entry_open"]), "frozen exact opening changed")
    frozen_research = reads["frozen_research"]
    w40 = reads["wave40_packets"]["EXACT_PUBLIC_FOUR_IDENTITIES_W40"]
    alternate = w40["arithmetic_preview"]
    settings = {
        "frozen": valuate(int(seat["parent_denominator"]), opening, share_ratio, fixed_price),
        "wave40": valuate(len(alternate["periods"][0]["eligibility"]["members"]), opening, share_ratio, fixed_price),
    }
    original = settings["frozen"]
    checked(Decimal(original["modeled_old_shares"]) == Decimal(seat["modeled_quantity"])
            and Decimal(original["entry_notional_usd"]) == Decimal(seat["buy_notional"])
            and original["fraction_receivable_usd"] == "0.36", "frozen exact arithmetic drift")
    captured = public["local_public_capture_at_utc"]
    original_nulls = deepcopy(frozen_research)
    original_nulls.update(benchmark_id="cfbi-frozen-original-null-diagnostic",
                          source="Read-only reconstruction of original sealed 68 unresolved members for 04 refusal")
    for period, group in zip(original_nulls["periods"],gap_sets,strict=True):
        checked(group <= set(period["eligibility"]["members"]), "formal gaps outside native input population")
        for member in group:
            period["member_gross_returns"][member] = None
    packets = {"original_nulls":original_nulls,"before_frozen_research":frozen_research,
               "frozen_holder_sensitivity":replace_one(frozen_research,settings["frozen"],captured,"frozen"),
               "before_wave40_research":alternate,
               "wave40_holder_sensitivity":replace_one(alternate,settings["wave40"],captured,"wave40"),
               "wave40_actual_eligibility_clock":w40["actual_reconstructed_receipt_clock"]}
    reports = run_native(registration,reads["market"]["benchmark_04_input"],packets,gap_sets)
    counts = {key:[sum(value is None for value in period["member_gross_returns"].values()) for period in packet["periods"]]
              for key,packet in packets.items()}
    checked(counts["before_frozen_research"] == [10,12,10] and counts["frozen_holder_sensitivity"] == [9,12,10]
            and counts["before_wave40_research"] == [5,4,4] and counts["wave40_holder_sensitivity"] == [4,4,4],
            "sensitivity changed unrelated missing seats")
    receipt = inspect_intake(reads["wave40"],public)
    result = {"status":"CFBI_PRIVATE_SEPARATE_HOLDER_SCENARIO_PRICED_FORMAL_68_UNCHANGED",
              "seat":seat, "native_label_ref":ref(labels), "native_label_excerpt":check_fields,
              "sources":sources,"licensed_local_evidence":market,"original_historical_intake":receipt,
              "legal_term":{"ratio":str(share_ratio),"fixed_fraction_cash_price_usd":str(fixed_price),
                            "legal_completion_date":"2021-01-20","successor_listing_date":"2021-01-21",
                            "whole_registered_old_share_cash_only_gross_usd":str(model.cents(share_ratio*fixed_price)),
                            "scope":"Virtual slot as a standalone holder; no broker aggregation, payment or availability inferred."},
              "scenarios":settings,"period_unknown_counts":counts,"formal_unknown_before_after":[68,68],
              "formally_added_values":0,"formal_cfbi_value":None,"genuine_settled_cash":None,
              "formal_open_issues":["Exact broker/custodian treatment of pooled predecessor shares and fractional allocation to this seat",
                                    "Original project received time or formally approved historical equivalent and recognized valuation policy",
                                    "Actual net cash or security posting and availability when invoked as settlement evidence"]}
    outputs = {"RESULT.json":result,"ISOLATED_04_PACKETS.json":packets,"ORIGINAL_04_READBACK.json":reports}
    for name,value in outputs.items():
        path = HERE / name
        if mode == "stage":
            path.write_text(json.dumps(value,ensure_ascii=False,indent=2) + "\n")
        checked(load(path) == value, f"sealed output differs {name}")
    print(result["status"], counts, ref(HERE/"RESULT.json")["sha256"])


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("stage","verify"))
    main(parser.parse_args().mode)
