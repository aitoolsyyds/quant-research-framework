"""Build proof for four frozen seats and independently read back a sealed SMTX exit."""
import argparse
from copy import deepcopy
import csv
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_UP, localcontext
from fractions import Fraction
import gzip
from hashlib import file_digest
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
LANES = HERE.parents[1]
MIRROR = HERE / "mirror"
OUT = HERE / "accepted"
SELECTION = LANES / "selection/wave21"
PRIOR = HERE.parent / "wave26"
BASE = HERE.parent / "wave25"
ADAPTER = ROOT / "05_数据与运行支撑/项目地图/V1.2中控联调"
sys.path[:0] = [str(MIRROR), str(ADAPTER), str(LANES / "portal"), str(LANES / "selection")]

from historical_portfolio import SCOPE, events_for, hash_body, require
from historical_slot_exit import MODEL, admitted_packet, slot_events
from historical_merger_registry import registered_run
from historical_03_to_04 import build_report, report_inputs, verify
from performance import document

KEYS = {"CFBI":"202012/SHARADAR:124153", "SMTX":"202102/SHARADAR:196081",
        "SYNC":"202102/SHARADAR:193887", "HMSY":"202102/SHARADAR:195491"}
PUBLIC = {
    "CFBI": (6, "3c01d2e234b273aef4f4e8f3327c07bee5fa4ce94d8b3967bc95fac81561e2a9"),
    "SMTX": (54, "027c133d74069db317481d368841e3629f04f0c2a13b652d44cc943db702b7b9"),
    "SYNC": (45, "b7e3a55608927f22e13d228b1b2a495034094e8e93ee8d230fe455292916b04d"),
    "HMSY": (50, "5620bc8bb1f4fce5a7a87a35adf72ff3fe66fe0f0186e955f9650a2afa2826a3")
}


def ref(path):
    with path.open("rb") as handle:
        return dict(path=str(path), bytes=path.stat().st_size, sha256=file_digest(handle,"sha256").hexdigest())


def check(path, expected):
    actual = ref(path)
    require(actual["sha256"] == expected, "FROZEN_INPUT_CHANGED:" + path.name)
    return actual


def read(path):
    return json.loads(path.read_bytes())


def save(path, obj):
    body = json.dumps(obj, ensure_ascii=False, allow_nan=False, indent=2) + "\n"
    if path.exists():
        require(path.read_text() == body, "REOPENED_ARTIFACT_CHANGED:" + path.name)
    else:
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(body)


def prepare():
    seats = SELECTION / "selected_window_seats.csv"
    cmp_path = SELECTION / "comparison.json"
    prior_result = PRIOR / "RESULT.json"
    refs = [check(seats, "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325"),
            check(cmp_path, "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7"),
            check(prior_result, "1900eb20a233c15e34b9177c426041ba4401bdc19e50450598df170911126318")]
    comparison = read(cmp_path)
    prior = read(prior_result)
    disposition = prior["outputs"]["accepted/seat_dispositions.json"]
    refs.append(check(Path(disposition["path"]), disposition["sha256"]))
    rows = read(Path(disposition["path"]))
    require(sum(row["resolution"] == "UNKNOWN" for row in rows) == 53
            and sum(row["resolution"] == "UNKNOWN" and row["action_scope"] for row in rows) == 27,
            "PRIOR_CENSUS_CHANGED")
    mapped = {row["key"]:row for row in rows}
    require(all(mapped[key]["resolution"] == "UNKNOWN" and mapped[key]["action_scope"]
                for key in KEYS.values()), "SEAT_ALREADY_COVERED")
    fp = comparison["input_refs"]["contract"]
    contract_file = Path(fp["path"])
    refs.append(check(contract_file, fp["sha256"]))
    contract = read(contract_file)
    input_ref = {name:contract["inputs"][name] for name in ("quotes","actions")}
    input_ref.update(rights=contract["rights"], exceptions=contract["exceptions"],
                     calendar=comparison["input_refs"]["calendar"])
    for data in input_ref.values():
        refs.append(check(Path(data["path"]), data["sha256"]))
    exceptions = read(Path(contract["exceptions"]["path"]))
    folders = {}
    for ticker,(alert,sha) in PUBLIC.items():
        source = HERE / "public" / (ticker+"_nasdaq.html")
        folders[ticker] = {**check(source,sha),
                           "url":f"https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2021-{alert}"}
    text = (HERE / "public/SMTX_nasdaq.html").read_text()
    require(all(t in text for t in ("832682207", "prior to the market open on April 5, 2021",
                                    "8 p.m. on April 1, 2021", "6.044")), "SMTX_OFFICIAL_SEQUENCE_CHANGED")
    cfbi_text = (HERE / "public/CFBI_nasdaq.html").read_text()
    require(all(t in cfbi_text for t in ("0.90686", "20369M104", "00832E103")), "CFBI_IDENTITY_OR_TERMS_CHANGED")
    with seats.open(newline="") as handle:
        source_rows = {key:row for row in csv.DictReader(handle)
                       if (key:=f'{row["score_month"]}/{row["security_id"]}') in KEYS.values()}
    horizon_clocks = {r[column] for r in source_rows.values() for column in ("entry_at", "exit_at")}
    horizon_dates = {x[:10] for x in horizon_clocks}
    with gzip.open(input_ref["calendar"]["path"], "rt", newline="") as handle:
        opens = {datetime.fromisoformat(row["open"]).isoformat() for row in csv.DictReader(handle)
                 if row["session_date"] in horizon_dates}
    require(opens == horizon_clocks, "ORIGINAL_OPEN_CALENDAR_CHANGED")
    def parquet(kind, columns, filters):
        return pq.read_table(input_ref[kind]["path"], columns=columns, filters=filters,
                             pre_buffer=False, use_threads=False).to_pylist()

    quote_columns = ["permaticker","date","ticker","open","close","closeunadj","volume","zero_volume","field_issue_mask",
                     "lastupdated"]
    def quotes(sid, times):
        raw = parquet("quotes", quote_columns, [("permaticker","==",sid),
                     ("date","in",[date.fromisoformat(instant[:10]) for instant in times])])
        return {row["date"].isoformat():{**row,"date":row["date"].isoformat(),
                                        "lastupdated":row["lastupdated"].isoformat()} for row in raw}

    def valid(quote, ticker):
        return (quote["ticker"] == ticker and quote["open"] > 0 and quote["close"] == quote["closeunadj"]
                and quote["volume"] > 0 and not quote["zero_volume"] and quote["field_issue_mask"] == 0)

    def actions(sid,start,end):
        columns = ["permaticker","date","ticker","action","contraticker","contra_permaticker","value",
                   "official_unittype","known_additional_rights_exception"]
        return parquet("actions", columns, [("permaticker","==",sid),("date",">=",start[:10]),("date","<=",end[:10])])

    smtx = source_rows[KEYS["SMTX"]]
    left,right = (smtx[name] for name in ("entry_at","exit_at"))
    licensed = quotes(196081,[left,right])
    require(set(licensed) == {left[:10],right[:10]} and
            all(valid(licensed[day], "SMTX") for day in licensed)
            and smtx["exchange_at_decision"] == "NASDAQ" and smtx["last_trade_exit_date"] == right[:10]
            and all(Decimal(str(licensed[t[:10]]["open"])) == Decimal(smtx[field])
                    for t,field in ((left,"entry_open"),(right,"exit_open")))
            and all(Decimal(str(licensed[t[:10]]["volume"])) == Decimal(smtx[field])
                    for t,field in ((left,"entry_daily_volume"),(right,"exit_daily_volume"))),
            "SMTX_ENTRY_OR_EXIT_OPEN_NOT_ADMITTED")
    listed = actions(196081,left,right)
    require({row["action"] for row in listed} == {"delisted","acquisitionby","acquisitioncash"}
            and {row["date"] for row in listed} == {right[:10]}
            and len(listed) == 3 and not any(row["known_additional_rights_exception"] for row in listed)
            and not any(row["security_id"] == smtx["security_id"] and left[:10] <= row["event_date"] <= right[:10]
                        for row in exceptions), "SMTX_UNRESOLVED_ADDITIONAL_ACTION")
    smtx_proof = dict(security_id=smtx["security_id"], ticker="SMTX", cusip="832682207",
        last_day_halt_confirmed_at="2021-04-02T00:00:00+00:00", legal_effective_date="2021-04-05",
        market_opening_auction_size=None, observed_daily_volume_only=True,
        no_merger_cash_or_right_at_exit=True, actual_broker_cash_at=None, original_system_intake_at=None,
        independent_issuer_source="https://www.sec.gov/Archives/edgar/data/1108320/000156459021017517/smtx-8k_20210405.htm",
        exchange=folders["SMTX"], licensed_quotes=licensed, vendor_actions=listed,
        open_refs={x:hash_body([input_ref["quotes"]["sha256"],x,licensed[x[:10]]]) for x in (left,right)},
        source_sha256={Path(v["path"]).name:v["sha256"] for v in refs})
    packet = dict(seat=smtx,evidence=smtx_proof,config=dict(scope=SCOPE,currency="USD",
        account_id="wave27-smtx-frozen-exit",model_basis=MODEL,pricing="vendor_split_normalized",
        matching="modeled_complete_fill_at_observed_open",fee_bps=10,starting_cash=smtx["starting_slot_usd"],
        seat_sha256=hash_body(smtx),evidence_sha256=hash_body(smtx_proof)))

    cfbi = source_rows[KEYS["CFBI"]]
    left,right = cfbi["entry_at"],cfbi["exit_at"]
    cfbi_grid = quotes(124153,[left,right])
    afbi_grid = quotes(633041,["2021-01-21",right])
    related = actions(124153,left,right)
    require(list(cfbi_grid) == [left[:10]] and valid(cfbi_grid[left[:10]],"CFBI")
            and valid(afbi_grid[right[:10]],"AFBI")
            and len([v for v in related if v["action"]=="mergerto" and v["contraticker"]=="AFBI"
                     and v["contra_permaticker"]==633041]) == 1, "CFBI_AFBI_BINDING_CHANGED")
    theoretical_ratio = Decimal("0.90686")
    with localcontext() as c:
        c.prec=48
        raw_successor = Decimal(cfbi["modeled_quantity"])*theoretical_ratio
        raw_cash = raw_successor*Decimal(10)
        raw_stock = raw_successor*Decimal(str(afbi_grid[right[:10]]["open"]))
    result = {
        "SMTX": dict(status="REPLAYABLE_ORIGINAL_STOCK_EXIT", key=KEYS["SMTX"], evidence=smtx_proof),
        "CFBI": dict(status="HOLD_NO_CONFIRMED_CUSTODY_ALLOCATION",key=KEYS["CFBI"], old_cusip="20369M104",
            successor="SHARADAR:633041",successor_cusip="00832E103",legal_effective_date="2021-01-20",
            market_first_new_symbol_date="2021-01-21", published_exchange_ratio=str(theoretical_ratio),
            actual_account_stock_allocation=None,actual_account_fractional_cash=None,actual_broker_cash_at=None,
            old_entry=cfbi_grid, successor_quotes=afbi_grid, vendor_actions=related, exchange=folders["CFBI"],
            issuer_filing="https://www.sec.gov/Archives/edgar/data/1823406/000094337421000040/form8k_012021.htm",
            prospectus="https://www.sec.gov/Archives/edgar/data/1823406/000119312520301270/d26823d424b3.htm",
            stock_option_ratio_reference_only="https://www.sec.gov/Archives/edgar/data/1823406/000156459021017146/afbi-ex1011_221.htm",
            unposted_sensitivity=dict(qty_mathematical_before_holder_rounding=str(raw_successor),
                economic_stock_value_pro_rata_assumption=str(raw_stock),
                cash_value_if_entire_slice_allocated_as_holder_fraction=str(raw_cash),
                definition="Undiscounted dollar amounts under alternative assumptions. Neither branch is admitted as booked wealth."),
            reason="Offering price is a cash-in-lieu basis for fractional AFBI only. The frozen model seat is a sub-share slice and does not identify broker aggregation, beneficial ownership, or whole-share versus fraction allocation."),
        "SYNC": dict(status="HOLD_NO_PREOPEN_COMPLETION_DISCLOSURE",key=KEYS["SYNC"],cik="0001408278",
            old_cusip="871561106",usd_per_share="2.20",legal_date="2021-04-01",
            completion_public_at=None,broker_cash_at=None,exchange=folders["SYNC"],
            issuer_completion="https://www.sec.gov/Archives/edgar/data/1408278/000119312521103408/d135486d8k.htm",
            tender_acceptance="https://www.sec.gov/Archives/edgar/data/1408278/000119312521101426/d165418dex99a1h.htm",
            reason="March 31 tender acceptance announcement still refers to the back-end merger prospectively. Nasdaq's later wording puts the legal closing before the open, but supplies no intraday timestamp of that version."),
        "HMSY": dict(status="HOLD_NO_PREOPEN_COMPLETION_DISCLOSURE",key=KEYS["HMSY"],cik="0001196501",
            old_cusip="40425J101",usd_per_share="37.00",legal_date="2021-04-01",
            completion_public_at=None,broker_cash_at=None,exchange=folders["HMSY"],
            issuer_completion="https://www.sec.gov/Archives/edgar/data/1196501/000110465921045610/tm2111544d1_8k.htm",
            form25_index="https://www.sec.gov/Archives/edgar/data/1196501/000135445721000440/0001354457-21-000440-index.html",
            form25_accepted_et="2021-04-01 15:14:26",
            form8k_index="https://www.sec.gov/Archives/edgar/data/1196501/000110465921045610/0001104659-21-045610-index.html",
            form8k_accepted_et="2021-04-01 16:40:52",
            reason="The exchange Form 25 and issuer 8-K arrive after the cut-off. The original clearing memo specifies a date without intraday distribution. An overnight trading halt does not establish public final closing.")
    }
    for ticker in ("SYNC","HMSY"):
        item = source_rows[KEYS[ticker]]
        audit = result[ticker]
        grid = quotes(int(item["security_id"].split(":")[1]),[item["entry_at"],item["exit_at"]])
        start_date = item["entry_at"][:10]
        require(list(grid) == [start_date] and valid(grid[start_date],ticker), "TIMING_SEAT_QUOTE_CHANGED")
        audit.update(quote_grid=grid, original_horizon=item["exit_at"], seat_sha256=hash_body(item))
    mapped[KEYS["SMTX"]].update(previous_resolution="UNKNOWN",resolution="WAVE27_PRE_MERGER_ORDINARY_EXIT",
                                reason="Both exact old common openings pass the licensed quote gate; legal cash merger follows this horizon.",
                                sources=[folders["SMTX"]["url"],smtx_proof["independent_issuer_source"]])
    for name in ("CFBI","SYNC","HMSY"):
        mapped[KEYS[name]].update(reason=result[name]["reason"])
    return packet, result, rows, refs+list(folders.values()), source_rows


def execute(packet, audit, rows, refs, all_seats, read_only):
    book_path=OUT/"ledger.sqlite3"
    native=[]
    smtx=OUT/"SMTX_03_packet.json"

    def call(cli,mode,src,dst,expected=0,error=None):
        argv=[sys.executable,"-B",str(MIRROR/cli),mode,"--packet",str(src),"--db",str(dst)]
        proc=subprocess.run(argv,cwd=HERE,text=True,capture_output=True,timeout=15)
        require(proc.returncode==expected and (error is None or error==proc.stderr.strip()),
                f"NATIVE_03:{src.name}:{proc.returncode}:{proc.stderr}")
        native.append(dict(argv=argv,exit_code=proc.returncode,stderr=proc.stderr.strip(),source=ref(src)))
        return json.loads(proc.stdout) if expected==0 else None

    ordinary="historical_slot_exit.py"
    merger="historical_merger_cli.py"
    sealed=admitted_packet(packet)
    if not read_only:
        opened=call(ordinary,"replay",smtx,book_path)
        stable=ref(book_path)
        require(call(ordinary,"replay",smtx,book_path)==opened and ref(book_path)==stable,"DUPLICATE_WROTE_LEDGER")
    book=call(ordinary,"read",smtx,book_path)
    stable=ref(book_path)
    require(book["run_id"]==sealed["run_id"] and book["events"]==events_for(packet)
            and book["events"][-1]["ledger_id"]==sealed["terminal_ledger_id"],"TRUSTED_03_BOOK_DIFFERS")
    with sqlite3.connect(book_path.as_uri()+"?mode=ro",uri=True) as db:
        require(db.execute("SELECT COUNT(*) FROM portfolio_runs").fetchone()==(1,)
                and db.execute("SELECT COUNT(*) FROM portfolio_events").fetchone()==(4,)
                and db.execute("PRAGMA quick_check").fetchone()==("ok",),"DB_CARDINALITY_OR_INTEGRITY")
    latest=OUT/"run_metadata.json"
    if not read_only and not latest.exists():
        save(latest,{"local_04_input_complete_at":datetime.now(timezone.utc).isoformat()})
    ready=read(latest)["local_04_input_complete_at"]
    with localcontext() as context:
        context.prec=48
        receipt_count=verify(book)
        ledger=report_inputs(book,ready)
        report=build_report(ledger)
    seat=packet["seat"]
    end=book["events"][-1]
    buy,sell=book["events"][1]["fills"][0],end["fills"][0]
    independent_sell=(Decimal(seat["modeled_quantity"])*Decimal(seat["exit_open"])).quantize(Decimal(".01"),
                                                                                            rounding=ROUND_HALF_UP)
    exact=Fraction(seat["residual_cash_after_buy"])+Fraction(independent_sell)-Fraction(sell["fee"])
    require(receipt_count==2 and buy["quantity"]==sell["quantity"]==seat["modeled_quantity"]
            and sell["side"]=="sell" and Decimal(sell["notional"])==independent_sell
            and Fraction(end["nav_exact"])==Fraction(end["cash"])==exact and not end["positions"]
            and not end.get("cash_receivables")
            and report["source_ledger_sha256"]==document(book)[1]
            and report["benchmarks"]["eligible_universe_equal_weight"]["status"]=="missing"
            and report["net_return_pct"]=="2.68000000","INDEPENDENT_04_CALCULATION_DIFFERS")
    previous=[]
    for wave in (BASE,PRIOR):
        prior_db=wave/"accepted/ledger.sqlite3"
        before=ref(prior_db)
        for item in read(wave/"accepted/verification.json")["cases"]:
            ticker=item["ticker"]
            folder=wave/"accepted"/ticker
            old=call(merger,"read",folder/"03_packet.json",prior_db)
            require(old==read(folder/"03_book.json") and verify(old)==1,"ACCEPTED_MERGER_REGRESSION")
            registered_run(old["run_id"],old["config"])
            previous.append(ticker)
        require(ref(prior_db)==before,"PRIOR_MERGER_DB_CHANGED")
    obligations=read(SELECTION/"comparison.json")["original_strategy_reports"]
    ordinary_fills=0
    for old in obligations.values():
        original=read(Path(old["source_book_ref"]["path"]))
        old_packet=read(Path(old["source_book_ref"]["path"]).with_name("03_packet.json"))
        require(events_for(old_packet)==original["events"] and verify(original)==old["fills"],
                "ORDINARY_STOCK_REGRESSION")
        ordinary_fills+=old["fills"]

    if not read_only:
        uncreated=OUT/"rejected.sqlite3"
        for ticker in ("CFBI","SYNC","HMSY"):
            seat_row=all_seats[KEYS[ticker]]
            proposal=dict(config=dict(model_basis="frozen_slot_cash_merger_receivable",scope=SCOPE),seat=seat_row,
                          evidence=dict(audit[ticker], gate="review_only"))
            for field in ("seat","evidence"):
                proposal["config"][field+"_sha256"]=hash_body(proposal[field])
            src=OUT/"reject"/(ticker+".json")
            save(src,proposal)
            call(merger,"replay",src,uncreated,2,"CASH_MERGER_PACKET_NOT_REGISTERED")
            call(ordinary,"replay",src,uncreated,2,"FROZEN_SLOT_EXIT_NOT_REGISTERED")
        for name, field, new in (("bad_exit_quote","open_refs",{seat["exit_at"]:"a"*64}),
                                 ("incorrect_early_halt","last_day_halt_confirmed_at",seat["exit_at"]),
                                 ("false_broker_credit","actual_broker_cash_at",seat["exit_at"])):
            candidate=deepcopy(packet)
            candidate["evidence"][field]=new
            candidate["config"]["evidence_sha256"]=hash_body(candidate["evidence"])
            src=OUT/"reject"/(name+".json")
            save(src,candidate)
            call(ordinary,"replay",src,uncreated,2,"FROZEN_SLOT_EXIT_NOT_REGISTERED")
        require(not uncreated.exists() and ref(book_path)==stable,"REJECTED_CASE_CHANGED_DB")
        rewritten=OUT/"reject"/"rewritten_chain.sqlite3"
        shutil.copyfile(book_path,rewritten)
        with sqlite3.connect(rewritten) as db:
            new_config={name:value for name,value in book["config"].items() if name!="model_basis"}
            db.execute("UPDATE portfolio_runs SET config=? WHERE run_id=?",(json.dumps(new_config),book["run_id"]))
            last={k:v for k,v in end.items() if k not in ("ledger_id","opening_exit_evidence_sha256")}
            last["ledger_id"]=hash_body(last)
            db.execute("UPDATE portfolio_events SET snapshot=? WHERE run_id=? AND seq=3",
                       (json.dumps(last),book["run_id"]))
        call(ordinary,"read",smtx,rewritten,2,"FROZEN_SLOT_EXIT_NOT_REGISTERED")
    remaining=[x for x in rows if x["resolution"]=="UNKNOWN"]
    report_set={"SMTX_03_book":book,"SMTX_04_input":ledger,"SMTX_04_report":report}
    summary=dict(status="PASS_BOUNDED_ORDINARY_EXIT",tickers=audit,research_unknown_before=53,
        research_unknown_after=len(remaining),action_unknown_before=27,action_unknown_after=sum(x["action_scope"] for x in remaining),
        formal_unknown=68,formal_labels_added=0,merger_reports_revalidated=previous,ordinary_stock_fills=ordinary_fills,
        source_refs=refs,sm_tx=result_for(book,report,buy,sell,available_at=ready))
    if read_only:
        for name,value in report_set.items():
            require(read(OUT/(name+".json"))==value,"REOPENED_04_OUTPUT_CHANGED")
        require(read(OUT/"verification.json")==summary,"REOPENED_04_SUMMARY_CHANGED")
    else:
        for name,value in report_set.items():
            save(OUT/(name+".json"),value)
        save(OUT/"verification.json",summary)
        save(OUT/"native_commands.json",native)
    print(json.dumps(dict(mode="read" if read_only else "replay",positive=1,rejected=sum(x["exit_code"]==2 for x in native),
                          native_subprocesses=len(native),before=53,after=len(remaining),prior_mergers=len(previous))))


def result_for(book,report,buy,sell,available_at):
    return dict(run_id=book["run_id"],fills=[buy,sell],cash=book["events"][-1]["cash"],opening_return=report["net_return_pct"],
                fees=report["fees"],report_id=report["report_id"],ledger_event_count=len(book["events"]),
                holdings=book["events"][-1]["positions"],model_receivable=0,recorded_at=available_at)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=("propose","replay","read"))
    args=parser.parse_args()
    packet,audit,rows,refs,all_seats=prepare()
    if args.mode=="propose":
        events=slot_events(packet)
        registry=dict(run_id=hash_body(packet),config_sha256=hash_body(packet["config"]),
                      seat_sha256=hash_body(packet["seat"]),evidence_sha256=hash_body(packet["evidence"]),
                      terminal_ledger_id=events[-1]["ledger_id"])
        save(HERE/"registry_proposal.json",registry)
        save(OUT/"SMTX_03_packet.json",packet)
        save(OUT/"seat_dispositions.json",rows)
        print(json.dumps(dict(proposed=1,by_research_scope=4,run_id=registry["run_id"])))
    else:
        require(read(OUT/"SMTX_03_packet.json")==packet and read(OUT/"seat_dispositions.json")==rows,
                "FROZEN_PACKET_CHANGED_AFTER_PROPOSAL")
        execute(packet,audit,rows,refs,all_seats,args.mode=="read")


if __name__=="__main__":
    main()

