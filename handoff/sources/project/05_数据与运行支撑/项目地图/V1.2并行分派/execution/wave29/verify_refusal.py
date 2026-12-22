"""Fail-closed checks for the two separated 2021Q1 warrant components."""
from copy import deepcopy
from datetime import datetime, timezone
from fractions import Fraction
from hashlib import file_digest
import csv
import json
from pathlib import Path
import subprocess
import sys

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[4]
LANES=HERE.parents[1]
CORE=ROOT/"03_风控与交易执行/V1.2自有模拟"
ADAPTER=ROOT/"05_数据与运行支撑/项目地图/V1.2中控联调"
BASE=HERE.parent/"wave28"
OUT=HERE/"verification"
SOURCE=LANES/"selection/wave21"
sys.path[:0]=[str(CORE),str(ADAPTER),str(LANES/"portal"),str(LANES/"selection")]

from historical_portfolio import load_book, hash_body, require
from historical_03_to_04 import build_report, report_inputs, verify
from performance import document

IDS={
 "INAQU":dict(seat="SHARADAR:633455", old_warrant="INAQW", old_cusip="457821114",
              warrant="MILEW", warrant_cusip="591697115", listing_from="2021-02-10", per_unit="1/3"),
 "AMCIU":dict(seat="SHARADAR:633512", old_warrant="AMCIW", old_cusip="00165R119",
              warrant="ADNWW", warrant_cusip="00788A113", listing_from="2021-02-05", per_unit="1")
}


def read(path):
    return json.loads(path.read_bytes())


def ref(path):
    with path.open("rb") as handle:
        return dict(path=str(path),sha256=file_digest(handle,"sha256").hexdigest(),bytes=path.stat().st_size)


def save(path,value):
    body=json.dumps(value,indent=2,ensure_ascii=False,allow_nan=False)+"\n"
    if path.exists():
        require(path.read_text()==body,"UNCHANGED_RECORD_EXPECTED:"+path.name)
    else:
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(body)


def evaluate():
    local=read(HERE/"local_readback.json")
    baseline=read(BASE/"accepted/verification.json")
    require(local["horizon_utc"]=="2021-03-01T14:30:00+00:00" and
            baseline["strict_frozen_unknown"]==68 and baseline["frozen_population"]==7899,
            "FROZEN_HORIZON_OR_POOL_CHANGED")
    require(all(not x for x in local["official_cusip_to_vendor_records"].values())
            and all(not x for x in local["warrant_alias_security_rows"].values())
            and all(not x["qualifying_name_or_alias"] for x in local["tables"].values())
            and not local["frozen_prices"]["warrant_rows"]
            and not local["full_stocks_coverage"]["target_rows"]
            and not local["full_stocks_coverage"]["provider_unmapped_alias_rows"]
            and all(not x["target_rows"] and x["TMTSU_control_rows"]>0 for x in local["kibot_index_checks"])
            and not local["kibot_symbol_files"],"NEW_WARRANT_DATA_REQUIRES_MANUAL_ADMISSION")
    probe={p["name"]:p for p in read(HERE/"public_probe.json")}
    nas_files={}
    for origin,spec in IDS.items():
        w=HERE/"public"/("Nasdaq_"+spec["warrant"]+".html")
        observation=probe[w.name]
        require(observation["status"]==200 and observation["sha256"]==ref(w)["sha256"],"OFFICIAL_NOTICE_CHANGED")
        text=w.read_text()
        require(all(x in text for x in (spec["old_warrant"],spec["old_cusip"],
                                         spec["warrant"],spec["warrant_cusip"])),"EXCHANGE_IDENTITY_CHANGED")
        nas_files[origin]=dict(ref(w),url=observation["url"])
    seatfile=SOURCE/"selected_window_seats.csv"
    require(ref(seatfile)["sha256"]=="4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325",
            "ORIGINAL_SEATS_CHANGED")
    with seatfile.open(newline="") as handle:
        rows={r["security_id"]:r for r in csv.DictReader(handle) if r["score_month"]=="202101"}
    result={}
    common_later_sources={
        "INAQU":"https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2022-186",
        "AMCIU":"https://nasdaqtrader.com/TraderNews.aspx?id=ECA2024-227"
    }
    for origin,spec in IDS.items():
        seat=rows[spec["seat"]]
        old=baseline["cases"][origin]
        require(seat["exit_at"]==local["horizon_utc"] and seat["outcome"]=="UNKNOWN_SLOT"
                and seat["membership_ticker"]==old["original_quote"]["ticker"]
                and seat["entry_model_status"]=="MODELED_ENTRY_PASSES"
                and old["warrant_cusip"]==spec["warrant_cusip"] and old["warrant_ticker"]==spec["warrant"]
                and old["warrant_per_unit"]==spec["per_unit"],"SEAT_OR_LEGAL_TERMS_CHANGED")
        mathematical=Fraction(seat["modeled_quantity"])*Fraction(spec["per_unit"])
        rights=(
           "One third of a public warrant per unit. No fractional warrants are issued upon separation; "
           "whole warrants may trade. No evidence shows how this fractional research seat maps to "
           "the intermediary's aggregate position or any compensation."
           if origin=="INAQU" else
           "One whole public warrant per whole unit. The contract rounds underlying shares down "
           "when required at exercise. It supplies no rule proving warrant allocation or a cash "
           "credit for this fractional research seat."
        )
        result[origin]=dict(spec,calendar_session="2021-03-01",venue="XNAS",target_open=local["horizon_utc"],
            market_auction_qty=None,historical_project_receipt_at=None,broker_warrant_allocation=None,
            cash_or_fractional_compensation=None,actual_custody_at=None,warrant_vendor_permanent_id=None,
            modeled_original_unit_qty=seat["modeled_quantity"],
            mathematical_warrant_equivalent_fraction=str(mathematical),
            base_common_open=old["successor_open_usd"],base_common_identity=old["successor_security_id"],
            base_common_cusip=old["successor_cusip"],base_common_vendor_display=old["successor_quote"]["open"],
            base_common_scale=old["unit_basis_price_scale"], exchange_notice=nas_files[origin],
            issuer_legal_sources=old["primary_legal_sources"],fractional_treatment=rights,
            later_action_source=common_later_sources[origin],admitted_warrant_open=None,
            decision="REJECT_NO_ADMITTED_CONTEMPORARY_WARRANT_OPEN_AND_CUSTODY_ALLOCATION_UNVERIFIED")
        if origin=="INAQU":
            result[origin]["public_quote_lead"]=old["unadmitted_public_price_lead"]
            result[origin]["later_adjustment_boundary"]="2022 Lemonade warrant exchange does not rebase the 2021 MILEW unit."
        else:
            result[origin]["public_quote_lead"]=dict(date=local["horizon_utc"],exact_old_nasdaq_open=None,
                products_discovered=["https://chartexchange.com/symbol/otc-adnww/historical/",
                                     "https://stockdataarchive.com/stocks/adnww/"],
                finding="Modern OTC series or a catalogue description does not supply a matched 2021 Nasdaq opening record.")
            result[origin]["later_adjustment_boundary"]="2024 ADN reverse split justifies normalizing the common-share control from 428.70 to 14.29, not an ADNWW price."
    evidence_date_only=dict(
      FINRA={k:probe[k] for k in ("FINRA_CNMS_20210301.txt","FINRA_FORF_20210301.txt")},
      free_itch_web_catalogues=[
         "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/",
         "https://emi.nasdaq.com/ITCH/Nasdaq%20BX%20ITCH/",
         "https://emi.nasdaq.com/ITCH/Nasdaq%20PSX%20ITCH/"],
      exact_session_listed_in_reviewed_public_itch_directories=False,
      access_document="https://nasdaqtrader.com/content/technicalSupport/specifications/dataproducts/ITCHFTP.pdf",
      distinction="FINRA fetch returned 403; this establishes no volume or price fact. "
                  "Daily aggregate volume cannot identify the market open. No premium source was accessed.")
    return result,rows,evidence_date_only,local,baseline


def check_native(decisions, rows, baseline):
    path=BASE/"accepted/MCACU_03_packet.json"
    original=read(path)
    receipt=read(BASE/"moderator_canonical/CANONICAL_READBACK.json")
    official=BASE/"accepted/ledger.sqlite3"
    initial=ref(official)
    commands=[]
    cli=CORE/"historical_unit_claim.py"
    blocked=OUT/"prohibited.sqlite3"

    def cli_run(name, src, mode, db, expected, error=None):
        argv=[sys.executable,"-B",str(cli),mode,"--packet",str(src),"--db",str(db)]
        p=subprocess.run(argv,cwd=HERE,timeout=15,capture_output=True,text=True)
        require(p.returncode==expected and (error is None or p.stderr.strip()==error),
                f"SOURCE_03_GATE_UNEXPECTED:{name}:{p.returncode}:{p.stderr}")
        commands.append(dict(name=name,argv=argv,returncode=p.returncode,stderr=p.stderr.strip(),input_ref=ref(src)))
        return json.loads(p.stdout) if expected==0 else None

    for origin,result in decisions.items():
        controls=[
            ("no_source",None,"not_available"),
            ("ordinary_share_substitution",result["base_common_open"],"ordinary_common_not_warrant"),
            ("zero_imputation","0","no_print_found"),
            ("substitute_daily_total_for_opening_qty",None,"daily_aggregate_only"),
        ]
        if origin=="INAQU":
            controls.append(("unadmitted_public_open",result["public_quote_lead"]["displayed_daily_open"],
                             "public_secondary_daily_display"))
        else:
            controls.append(("adjusted_common_for_warrant","428.7","underlying_share_adjustment"))
        for kind, price, method in controls:
            candidate=deepcopy(original)
            candidate.update(seat=rows[result["seat"]],proof={
                "original_security_id":result["seat"],"warrant_ticker":result["warrant"],
                "warrant_cusip":result["warrant_cusip"],"valuation_clock":result["target_open"],
                "warrant_per_unit":result["per_unit"],"proposal_warrant_price":price,"proposal_method":method,
                "admitted_source":None,"custody_allocation":None,"actual_intake":None})
            candidate["config"].update(account_id="wave29-rejected-"+origin.lower(),
                seat_sha256=hash_body(candidate["seat"]),proof_sha256=hash_body(candidate["proof"]))
            src=OUT/"refusals"/f"{origin}_{kind}.json"
            save(src,candidate)
            cli_run(origin+" "+kind,src,"replay",blocked,2,"UNIT_CLAIM_PACKET_NOT_REGISTERED")
            if kind in ("no_source","unadmitted_public_open","adjusted_common_for_warrant"):
                cli_run(origin+" "+kind+" read",src,"read",official,2,"UNIT_CLAIM_PACKET_NOT_REGISTERED")

    book=cli_run("prior positive canonical MCACU",path,"read",official,0)
    require(book==load_book(official,receipt["run_id"]) and verify(book)==1
            and receipt["formal_pool_admitted"] is False and ref(official)==initial
            and not blocked.exists(),"ORIGINAL_POSITIVE_OR_NO_SIDE_EFFECTS_FAILED")
    expected=read(BASE/"accepted/MCACU_04_report.json")
    stamp=read(BASE/"accepted/run_time.json")["at"]
    report=build_report(report_inputs(book,stamp))
    require(report==expected and report["report_id"]==receipt["report_id"]==baseline["report_id"]
            and report["source_ledger_sha256"]==document(book)[1]
            and report["benchmarks"]["eligible_universe_equal_weight"]["status"]=="missing",
            "EXISTING_CANONICAL_04_DID_NOT_REGENERATE")
    return commands,dict(db=initial,approved_existing_case="MCACU",report_id=report["report_id"],
                         frozen_pool_admitted=False,no_new_warrant_db=True,no_new_warrant_reports=True)


def main():
    cases,rows,public,local,prior=evaluate()
    commands,canonical=check_native(cases,rows,prior)
    decision=dict(status="BOTH_WARRANT_ROUTES_HELD",recorded_at=datetime.now(timezone.utc).isoformat(),
        public_market_probes=public,cases=cases,source_summary=ref(HERE/"local_readback.json"),
        canonical_regression=canonical,native_03_commands=len(commands),
        expected_refusals=sum(c["returncode"]==2 for c in commands),
        frozen_mother=7899,strict_unknown=68,unchanged_research_unknown_no_cash_policy=52,
        unchanged_research_unknown_five_cash_policy=47,promoted_seats=0,
        minimum_needed=[
            "A permitted record tying each warrant and its 2021 Nasdaq CUSIP or vendor permanent key to 2021-03-01 regular opening.",
            "Verify quote convention, price units per 2021 warrant, original versus adjusted basis, and independent positive session activity. A validated daily open can support a model mark; claiming auction liquidity needs the actual event quantity/condition.",
            "Separately bind the holder's no-redemption or redemption path and whole/fractional warrant allocation. Real custody delivery, cash and historical project receipt need their own timestamps."
        ])
    save(OUT/"native_03_commands.json",commands)
    (OUT/"VERIFICATION.json").write_text(json.dumps(decision,indent=2,ensure_ascii=False)+"\n")
    print(json.dumps(dict(verified_native_commands=len(commands),refused=decision["expected_refusals"],
                          prior_canonical_04_equal=True,additional_warrant_reports=0,remaining_cases=2)))


if __name__=="__main__":
    main()

