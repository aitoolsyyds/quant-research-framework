"""Audit three halted units and prove one isolated native gross valuation."""
import argparse
from copy import deepcopy
import csv
from datetime import date, datetime, timezone
from decimal import Decimal
from fractions import Fraction
from hashlib import file_digest
import gzip
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
LANES = HERE.parents[1]
MIRROR = HERE / "mirror"
OUT = HERE / "accepted"
SELECTION = LANES / "selection"
ORIGINAL = SELECTION / "wave21"
sys.path[:0] = [str(MIRROR), str(ROOT / "05_数据与运行支撑/项目地图/V1.2中控联调"),
                str(LANES / "portal"), str(SELECTION)]

from historical_unit_claim import MODEL, checked_packet, unit_claim_events
from historical_portfolio import SCOPE, events_for, hash_body, load_book, require
from historical_merger_registry import registered_run
from historical_03_to_04 import build_report, report_inputs, verify
from performance import document

SPECS = {
    "INAQU": dict(security=633455, original_cusip="457821304", frozen_ticker="INAQU1",
                  successor=631916, frozen_successor="MILE", successor_ticker="MILE", common_cusip="591697107",
                  option="MILEW", option_cusip="591697115", warrants="1/3", halt="2021-02-10",
                  effective="2021-02-09", adjustment=1, alert=18, legal=[
                    "https://www.sec.gov/Archives/edgar/data/1819035/000121390020024218/fs12020a3_insuacquisition2.htm",
                    "https://www.sec.gov/Archives/edgar/data/1819035/000121390021008472/ea135122-8k_metromile.htm"]),
    "MCACU": dict(security=633502, original_cusip="62401M205", frozen_ticker="MCACU1",
                  successor=631231, frozen_successor="PLBY", successor_ticker="PLBY", common_cusip="72814P109",
                  option=None, option_cusip=None, warrants="0", halt="2021-02-11",
                  effective="2021-02-10", adjustment=1, alert=20, legal=[
                    "https://www.sec.gov/Archives/edgar/data/1803914/000110465921006093/0001104659-21-006093-index.html",
                    "https://www.sec.gov/Archives/edgar/data/1803914/000110465920066453/tm2013769d7_ex4-3.htm",
                    "https://www.sec.gov/Archives/edgar/data/1803914/000110465921024317/tm216680d1_8k.htm",
                    "https://www.sec.gov/Archives/edgar/data/1803914/000110465921024317/0001104659-21-024317-index.htm"]),
    "AMCIU": dict(security=633512, original_cusip="00165R200", frozen_ticker="AMCIU1",
                  successor=113502, frozen_successor="ADNH", successor_ticker="ADN", common_cusip="00788A105",
                  option="ADNWW", option_cusip="00788A113", warrants="1", halt="2021-02-05",
                  effective="2021-02-04", adjustment=30, alert=14, legal=[
                    "https://www.sec.gov/Archives/edgar/data/1744494/000114036118044287/ex99_2.htm",
                    "https://www.sec.gov/Archives/edgar/data/1744494/000114036121003946/nc10019856x1_8k.htm",
                    "https://nasdaqtrader.com/TraderNews.aspx?id=ECA2024-227"])
}
PUBLIC = {
    "INAQU":"993e446e4943c1e1eb210a9bdf7040cec70839bc4dce56db259de00c395eda67",
    "MCACU":"9c3632464e74731654c2eff26db3fa800a56343cd211885c481421c016c33b95",
    "AMCIU":"6bdafc10dc884f796fa4c113c4d7bf0be77cea5a4df06ed2eacf1a6a0e36fab2",
    "ADN_split":"f684325f2cea9995fd8ca54a55030d36596153ee33ecd2e4e5b58998a6106fad"
}


def ref(path):
    with path.open("rb") as handle:
        return dict(path=str(path),bytes=path.stat().st_size,sha256=file_digest(handle,"sha256").hexdigest())


def check(path, sha):
    item=ref(path)
    require(item["sha256"]==sha,"SOURCE_CHANGED:"+path.name)
    return item


def read(path):
    return json.loads(path.read_bytes())


def save(path, value):
    body=json.dumps(value,indent=2,allow_nan=False,ensure_ascii=False)+"\n"
    if path.exists():
        require(path.read_text()==body,"READBACK_ARTIFACT_CHANGED:"+path.name)
    else:
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(body)


def prepare():
    seatfile=ORIGINAL/"selected_window_seats.csv"
    comparison=ORIGINAL/"comparison.json"
    disposition=SELECTION/"wave24/UNRESOLVED_SEATS.csv"
    identity=SELECTION/"wave22/identities.json"
    refs=[
        check(seatfile,"4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325"),
        check(comparison,"135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7"),
        check(disposition,"d7596d5edc02310cdfcaa463d456366cef6813ca2803ee657fd01e6b619522eb"),
        check(SELECTION/"wave24/RESULT.json","37a475443300473e40107269f0046493dcfcbdb3b1cb6e8203e95e4ebce57f45"),
        check(identity,"0f5b8517920c88d28abed9b36e5d64a4fbf8d40ee99efa67e2102266edb78748"),
        check(HERE.parent/"wave27/RESULT.json","53abdfa3ae3f491f66e7736424e6e91747fd6adb5c2e736b242d27105e276c04")]
    ids=read(identity)
    cmp=read(comparison)
    with seatfile.open(newline="") as h:
        original=list(csv.DictReader(h))
    require(len(original)==7899 and cmp["selected_window"]["unknown_seats"]==68,"MOTHER_CENSUS_CHANGED")
    with disposition.open(newline="") as h:
        pending=list(csv.DictReader(h))
    require(len(pending)==47,"RESEARCH_MERGE_BASELINE_CHANGED")
    contract_ref=cmp["input_refs"]["contract"]
    path=Path(contract_ref["path"])
    refs.append(check(path,contract_ref["sha256"]))
    contract=read(path)
    qref=contract["inputs"]["quotes"]
    aref=contract["inputs"]["actions"]
    for r in (qref,aref,contract["rights"],contract["exceptions"],cmp["input_refs"]["calendar"]):
        refs.append(check(Path(r["path"]),r["sha256"]))
    archives={sym:check(HERE/"public"/f"{sym}_nasdaq.html",sha) for sym,sha in PUBLIC.items()}
    refs.extend(archives.values())
    require("one-for-thirty (1-30)" in Path(archives["ADN_split"]["path"]).read_text(),"ADN_SPLIT_CHANGED")
    with gzip.open(cmp["input_refs"]["calendar"]["path"],"rt",newline="") as h:
        opens={r["session_date"]:datetime.fromisoformat(r["open"]).isoformat() for r in csv.DictReader(h)
               if r["session_date"] in ("2021-02-01","2021-03-01")}

    def prices(filters):
        return pq.read_table(qref["path"],columns=["permaticker","date","ticker","open","close","closeunadj",
            "volume","zero_volume","field_issue_mask","lastupdated"],filters=filters,use_threads=False,pre_buffer=False).to_pylist()

    def moves(filters):
        return pq.read_table(aref["path"],columns=["permaticker","date","ticker","action","contraticker",
            "contra_permaticker","value"],filters=filters,use_threads=False,pre_buffer=False).to_pylist()

    def qualified(row,ticker,scale):
        require(row["ticker"]==ticker and row["open"]>0 and row["volume"]>0 and not row["zero_volume"]
                and not row["field_issue_mask"] and row["closeunadj"]>0
                and Decimal(str(row["close"]))/Decimal(str(row["closeunadj"]))==scale,
                "PRICE_IDENTITY_OR_UNITS_REJECTED")

    proof={}
    seat_store={}
    for sym,spec in SPECS.items():
        sid=f'SHARADAR:{spec["security"]}'
        successor=f'SHARADAR:{spec["successor"]}'
        old_evidence=ids[str(spec["security"])]
        require(old_evidence["symbol"]==sym and old_evidence["cusip"]==spec["original_cusip"]
                and old_evidence["class"]=="unit","OLD_UNIT_CLASS_MISMATCH")
        row,=[r for r in original if r["score_month"]=="202101" and r["security_id"]==sid]
        prior,=[r for r in pending if r["score_month"]=="202101" and r["security_id"]==sid]
        entry,exit_at = row["entry_at"],row["exit_at"]
        require(entry==opens["2021-02-01"]==prior["entry_at"] and exit_at==opens["2021-03-01"]==prior["exit_at"]
                and row["parent_denominator"]==prior["frozen_denominator"]=="2629"
                and row["outcome"]=="UNKNOWN_SLOT" and row["frozen_label_status"]=="missing_quote"
                and row["entry_model_status"]=="MODELED_ENTRY_PASSES" and row["membership_ticker"]==spec["frozen_ticker"],
                "FROZEN_SEAT_OR_HORIZON_CHANGED")
        first=date.fromisoformat(entry[:10]);last=date.fromisoformat(exit_at[:10])
        unit,=prices([("permaticker","==",spec["security"]),("date","in",[first,last])])
        new,=prices([("permaticker","==",spec["successor"]),("date","==",last)])
        qualified(unit,spec["frozen_ticker"],1)
        qualified(new,spec["frozen_successor"],spec["adjustment"])
        require(unit["date"]==first and Decimal(str(unit["open"]))==Decimal(row["entry_open"])
                and Decimal(str(unit["volume"]))==Decimal(row["entry_daily_volume"]),"ORIGINAL_BUY_ROW_CHANGED")
        action_rows=moves([("permaticker","==",spec["security"]),("date",">=",entry[:10]),("date","<=",exit_at[:10])])
        relationship,=[x for x in action_rows if x["action"]=="relation" and x["contra_permaticker"]==spec["successor"]]
        require(relationship["contraticker"]==spec["frozen_successor"] and relationship["date"]==spec["effective"]
                and {r["action"] for r in action_rows}=={"relation","delisted","tickerchangefrom","tickerchangeto"},
                "FROZEN_RELATIONSHIP_DIFFERS")
        additional_splits=moves([("permaticker","==",spec["successor"]),("action","==","split"),
                                 ("date",">=", exit_at[:10])])
        if sym=="AMCIU":
            require(len(additional_splits)==1 and additional_splits[0]["date"]=="2024-05-14"
                    and abs(Fraction(additional_splits[0]["value"])-Fraction(1,30))<Fraction(1,100000),
                    "ADN_ADJUSTMENT_NOT_BOUND")
        else:
            require(not additional_splits,"CONTINUING_SHARE_UNIT_NEEDS_REVIEW")
        archive=Path(archives[sym]["path"]).read_text()
        require(all(x in archive for x in (sym,spec["common_cusip"],spec["successor_ticker"]))
                and (not spec["option"] or spec["option_cusip"] in archive),"EXCHANGE_SECURITY_INVALID")
        for quote in (unit,new):
            quote["date"]=quote["date"].isoformat()
            quote["lastupdated"]=quote["lastupdated"].isoformat()
        raw_open=Decimal(str(new["open"]))/spec["adjustment"]
        missing=spec["option"]
        if missing:
            warrant_rows=prices([("ticker","in",[missing,missing+"1"]),("date","==",last)])
            require(not warrant_rows,"WARRANT_NEW_BINDING_NEEDS_REVIEW")
        gross_right="0.1" if sym=="MCACU" else None
        proof[sym]=dict(original_security_id=sid, original_unit_cusip=spec["original_cusip"], successor_security_id=successor,
            successor_quote_ticker_when_listed=spec["successor_ticker"], successor_cusip=spec["common_cusip"],
            legal_effective_date=spec["effective"], market_suspension_session=spec["halt"],
            exchange_notice=f'https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2021-{spec["alert"]}',
            exchange_archive=archives[sym], primary_legal_sources=spec["legal"], original_quote=unit, successor_quote=new,
            opening_auction_quantity=None, successor_open_usd=str(raw_open), unit_basis_price_scale=str(spec["adjustment"]),
            common_per_unit="1", right_shares_per_unit=gross_right, warrant_per_unit=spec["warrants"],
            warrant_ticker=missing,warrant_cusip=spec["option_cusip"], warrant_open_admitted=None,
            original_market_end_open=None, seat_redemption_actual=None, historical_project_receipt_at=None,
            fractional_delivery_at=None, cash_available_at=None, actual_successor_available_to_sell_at=None,
            gross_common_only_mark=str(Fraction(row["modeled_quantity"])*Fraction(raw_open)),
            vendor_action_rows=action_rows, successor_later_splits=additional_splits,
            entry_ref=hash_body([qref["sha256"],entry,unit]),
            successor_quote_ref=hash_body([qref["sha256"],exit_at,new,str(raw_open)]))
        seat_store[sym]=row

    proof["INAQU"]["unadmitted_public_price_lead"]=dict(venue_ticker="MILEW", displayed_daily_open="5.0000",
        displayed_daily_volume="78437",source="https://chartexchange.com/symbol/nasdaq-milew/historical/",
        date="2021-03-01",assessment="Secondary public daily display; not in the frozen admitted quote source. "
        "No licensed original record, exact open-event sequence, or established custody allocation for this seat.")
    proof["INAQU"]["resolution"]="UNKNOWN_WITH_ADMISSIBLE_COMMON_COMPONENT_ONLY"
    proof["AMCIU"]["resolution"]="UNKNOWN_WITH_ADMISSIBLE_COMMON_COMPONENT_ONLY_AND_NO_WARRANT_MARK"
    proof["MCACU"].update(resolution="CONDITIONAL_GROSS_PRO_RATA_VALUE_ONLY",
        hold_assumption="common_not_redeemed",rights_allocation_assumption="gross_ratio_before_account_rounding",
        public_terms_and_completion_known_by="2021-02-17T05:00:00+00:00",
        public_timing_basis="Closing Form 8-K accepted 2021-02-16 16:55:24 New York, upper bound next NY midnight.",
        source_sha256={Path(x["path"]).name:x["sha256"] for x in refs},
        mandatory_allocation_unknown=True)
    row=seat_store["MCACU"]
    packet=dict(seat=row,proof=proof["MCACU"],config=dict(scope=SCOPE,currency="USD",
        model_basis=MODEL,account_id="wave28-conditional-mcacu-gross",fee_bps=10,
        matching="modeled_complete_fill_at_observed_open",starting_cash=row["starting_slot_usd"],
        seat_sha256=hash_body(row),proof_sha256=hash_body(proof["MCACU"])))
    return packet,proof,seat_store,refs,cmp


def invoke(packet, proof, seats, refs, comparison, read_only):
    command=[]
    cli=MIRROR/"historical_unit_claim.py"
    db=OUT/"ledger.sqlite3"
    registered=checked_packet(packet)

    def native(name,path,mode,target,exit_code=0,error=None):
        argv=[sys.executable,"-B",str(cli),mode,"--packet",str(path),"--db",str(target)]
        result=subprocess.run(argv,cwd=HERE,capture_output=True,text=True,timeout=15)
        require(result.returncode==exit_code and (error is None or error==result.stderr.strip()),
                f"NATIVE_03:{name}:{result.returncode}:{result.stderr}")
        command.append(dict(name=name,argv=argv,exit_code=result.returncode,stderr=result.stderr.strip(),packet=ref(path)))
        return json.loads(result.stdout) if exit_code==0 else None

    case=OUT/"MCACU_03_packet.json"
    require(read(case)==packet,"PACKET_CHANGED_AFTER_PROPOSAL")
    if not read_only:
        written=native("admit",case,"replay",db)
        immutable=ref(db)
        require(native("repeat",case,"replay",db)==written and ref(db)==immutable,"DUPLICATE_WROTE_YET_AGAIN")
    book=native("reopen",case,"read",db)
    immutable=ref(db)
    require(book["run_id"]==registered["run_id"] and book["events"]==events_for(packet) and verify(book)==1,
            "03_NATIVE_CHAIN_DIFFERS")
    with sqlite3.connect(db.as_uri()+"?mode=ro",uri=True) as connection:
        require(connection.execute("PRAGMA quick_check").fetchone()==("ok",)
                and connection.execute("SELECT COUNT(*) FROM portfolio_runs").fetchone()==(1,)
                and connection.execute("SELECT COUNT(*) FROM portfolio_events").fetchone()==(3,),"SQLITE_CHAIN_CARDINALITY")
    meta=OUT/"run_time.json"
    if not read_only and not meta.exists():
        save(meta,dict(at=datetime.now(timezone.utc).isoformat(),scope="local_research_input_available"))
    ready=read(meta)["at"]
    ledger=report_inputs(book,ready)
    report=build_report(ledger)
    first,last=book["events"][1:]
    qty=Fraction(packet["seat"]["modeled_quantity"])*Fraction(11,10)
    opening_cash=Fraction(packet["seat"]["residual_cash_after_buy"])
    end=opening_cash+qty*Fraction(proof["MCACU"]["successor_open_usd"])
    require(Fraction(last["nav_exact"])==end and Fraction(last["cash"])==Fraction(first["cash"])==opening_cash
            and report["source_ledger_sha256"]==document(book)[1]
            and report["source_ledger_id"]==last["ledger_id"]
            and report["benchmarks"]["eligible_universe_equal_weight"]["status"]=="missing"
            and report["execution_assumptions"]["portfolio_benchmark_admission"] is False,
            "04_REPORT_OR_GROSS_WEALTH_DIFFERS")
    old_fills=0
    for info in comparison["original_strategy_reports"].values():
        r=info["source_book_ref"]
        path=Path(r["path"])
        check(path,r["sha256"])
        old=read(path)
        require(events_for(read(path.with_name("03_packet.json")))==old["events"] and verify(old)==info["fills"],
                "ORIGINAL_ORDINARY_SCENARIO_CHANGED")
        old_fills+=info["fills"]
    mergers=[]
    for slot in ("wave25","wave26"):
        folder=HERE.parent/slot/"accepted"
        for data in read(folder/"verification.json")["cases"]:
            original=read(folder/data["ticker"]/"03_book.json")
            db_book=load_book(folder/"ledger.sqlite3",original["run_id"])
            require(db_book==original and verify(db_book)==1,"ACCEPTED_MERGER_CHANGED")
            registered_run(db_book["run_id"],db_book["config"])
            mergers.append(db_book["run_id"])
    smtx=HERE.parent/"wave27/accepted"
    current=read(smtx/"SMTX_03_book.json")
    from decimal import localcontext
    with localcontext() as context:
        context.prec=48
        require(load_book(smtx/"ledger.sqlite3",current["run_id"])==current and verify(current)==2,
                "EXISTING_ORDINARY_SPECIAL_SLOT_CHANGED")

    if not read_only:
        bad_db=OUT/"must_not_be_created.sqlite3"
        mutations=[]
        for sym in ("INAQU","AMCIU"):
            mutations.append((sym,dict(config=dict(packet["config"],account_id="unapproved-"+sym),
                                       seat=seats[sym],proof=proof[sym])))
        for name, key, value in (
            ("remove_right","right_shares_per_unit","0"), ("pretend_delivered","fractional_delivery_at","2021-02-16T20:00:00+00:00"),
            ("unsafe_timing","public_terms_and_completion_known_by",packet["seat"]["exit_at"]),
            ("alter_open","successor_open_usd","0"),
            ("cash_credit","cash_available_at","2021-03-01T14:29:59+00:00"),
            ("apply_unconditional","rights_allocation_assumption","account_fractional_allocation_proven")):
            bad=deepcopy(packet)
            bad["proof"][key]=value
            mutations.append((name,bad))
        for name,bad in mutations:
            bad["config"]["seat_sha256"]=hash_body(bad["seat"])
            bad["config"]["proof_sha256"]=hash_body(bad["proof"])
            path=OUT/"reject"/f"{name}.json"
            save(path,bad)
            native(name,path,"replay",bad_db,2,"UNIT_CLAIM_PACKET_NOT_REGISTERED")
            native(name+"_read",path,"read",db,2,"UNIT_CLAIM_PACKET_NOT_REGISTERED")
        require(not bad_db.exists() and ref(db)==immutable,"REJECTED_PACKET_CHANGED_DATABASE")
    summary=dict(conditionally_valued="202101/SHARADAR:633502",
        basis="unredeemed public unit, gross rights before fractional rounding, no sell order",
        frozen_population=7899, strict_frozen_unknown=68,
        unchanged_research_unknown_no_cash_retention_policy=52,
        unchanged_research_unknown_with_five_cash_retention_scenarios=47,
        counterfactual_if_conditional_mark_adopted_excluding_cash_policy=51,
        counterfactual_if_conditional_mark_adopted_including_cash_policy=46,
        formal_same_pool_return=None, official_project_historical_receipt=None, verified_source_refs=refs,
        cases=proof, official_stocks_read_recomputed_fills=old_fills, prior_cash_merger_books=len(mergers),
        prior_smtx_fills=2, report_id=report["report_id"], exact_nav=last["nav_exact"],
        modeled_residual_cash=last["cash"], gross_claim_quantity=last["positions"],
        modeled_nav_return_pct=report["net_return_pct"], actual_broker_cash_at=None)
    for name,value in (("MCACU_03_book",book),("MCACU_04_input",ledger),("MCACU_04_report",report),("verification",summary)):
        path=OUT/(name+".json")
        if read_only:
            require(read(path)==value,"READ_ONLY_RUN_RESULT_CHANGED:"+name)
        else:
            save(path,value)
    if not read_only:
        save(OUT/"native_commands.json",command)
    print(json.dumps(dict(reopen=read_only,conditional_reports=1,held_unresolved=2,events=len(book["events"]),
                          subprocesses=len(command),refused=sum(x["exit_code"]==2 for x in command),
                          formal_new=0,prior_checked=len(mergers)+1)))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=("propose","replay","read"))
    args=parser.parse_args()
    packet,proof,seats,refs,comparison=prepare()
    if args.mode=="propose":
        output=unit_claim_events(packet)
        proposed=dict(run_id=hash_body(packet),config_sha256=hash_body(packet["config"]),
                      proof_sha256=hash_body(packet["proof"]),seat_sha256=hash_body(packet["seat"]),
                      terminal_ledger_id=output[-1]["ledger_id"])
        save(HERE/"registry_proposal.json",proposed)
        save(OUT/"MCACU_03_packet.json",packet)
        print(json.dumps(dict(proposed=1,run_id=proposed["run_id"])))
    else:
        invoke(packet,proof,seats,refs,comparison,args.mode=="read")


if __name__=="__main__":
    main()

