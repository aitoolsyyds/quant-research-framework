"""Drive the candidate one-shot opening command through the original P1 and Portal interfaces."""
import argparse
from collections import Counter
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import select
import sqlite3
import subprocess
import sys
from urllib.parse import urlencode
from urllib.request import urlopen
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
MAP = Path("05_数据与运行支撑/项目地图")
WORK = MAP/"V1.2并行分派"
P1 = MAP/"V1.2_P1共用测试包_1.0.0"
P2 = MAP/"V1.2_P2固定样例联验"
ENGINE = WORK/"execution/continuous_paper.py"
MARKET = WORK/"execution/market_fixture.json"
REPORT = MAP/"V1.2中控联调/continuous_report.py"
PORTAL_API = WORK/"portal/portal_api.py"
FROZEN_TARGET = ROOT/P2/"one_command_run_002/02_target.json"
DAY1 = "2026-12-08T14:30:00Z"
DAY2 = "2026-12-09T14:30:00Z"
DAY3 = "2026-12-10T14:30:00Z"
DAY4 = "2026-12-11T14:30:00Z"
MANIFEST = "58b36d4dbd6e0d7a233341bcdfd35fe65a5ed1d2bef2ac20e9ee1860c74685d9"

sys.path.insert(0,str(HERE.parent))
from performance import document, instant, timestamp
from history import PortalHistory


def read(p):
    return json.loads(p.read_bytes())


def digest(p):
    return sha256(p.read_bytes()).hexdigest()


def write(p,obj):
    p.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+"\n")
    return p


class Verify:
    def __init__(self, tree, out, baseline):
        self.tree,self.out,self.baseline=tree,out,baseline
        self.db=out/"execution.sqlite3"
        self.market=self.tree/MARKET
        self.market_sha=digest(self.market)
        self.logs=[]

    def command(self, name, program, *args, expected=0, reason=None, save=None):
        argv=[sys.executable,"-B",str(self.tree/program),*map(str,args)]
        process=subprocess.run(argv,cwd=self.tree,capture_output=True,text=True,timeout=16)
        self.logs.append({"name":name,"command":argv,"cwd":str(self.tree),"exit_code":process.returncode,"stderr":process.stderr})
        assert process.returncode==expected,(name,process.stdout,process.stderr)
        if reason:
            assert reason in process.stderr,(name,process.stderr)
        value=json.loads(process.stdout) if process.stdout else None
        if save:
            write(self.out/save,value)
        return value

    def engine(self,name,*args,db=None,**kw):
        return self.command(name,ENGINE,"--db",db or self.db,*args,**kw)

    def submit(self,name,target,context,db=None,**kw):
        return self.engine(name,"submit","--target",target,"--market",self.market,"--market-sha256",self.market_sha,
                           "--context",context,db=db,**kw)

    def receive(self,name,target,event,at,db=None,**kw):
        return self.engine(name,"receive-open","--target-id",target,"--event-id",event,"--received-at",at,db=db,**kw)

    def advance(self,name,target,kind,at,*extra,**kw):
        return self.engine(name,"advance","--target-id",target,"--event-id",name,"--kind",kind,"--at",at,*extra,**kw)

    def rows(self,db=None):
        path=(db or self.db).resolve()
        with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as data:
            return [list(row) for row in data.execute("SELECT seq,event_id,kind,fill_id FROM execution_event ORDER BY seq")]

    def candidate(self,label,session,at,baseline,desired,fee="1.00"):
        original=read(FROZEN_TARGET)["target"]
        payload={**original,"position_id":baseline["ledger_id"],"market_fixture_sha256":self.market_sha,
                 "market_context_id":session,"decision_at":at[:10]+"T14:00:00Z","earliest_execution_at":at,
                 "expires_at":at[:10]+"T20:00:00Z","target_quantity":desired,"fee_cap":fee}
        ident=document(payload)[1]
        return write(self.out/f"{label}_target.json",{"status":"TARGET","target_id":ident,"target":payload}),ident

    @contextmanager
    def service(self,db):
        argv=[sys.executable,"-B",str(self.tree/PORTAL_API),"--db",str(db),"serve","--port","0"]
        with subprocess.Popen(argv,cwd=self.tree,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as process:
            try:
                ready,_,_=select.select([process.stdout],[],[],8)
                assert ready
                url=process.stdout.readline().strip()
                assert url.startswith("http://127.0.0.1:")
                yield url
            finally:
                process.terminate()
                _,stderr=process.communicate(timeout=6)
                assert process.returncode==-15
                self.logs.append({"name":"original_Portal_feedback_HTTP","command":argv,"cwd":str(self.tree),
                                  "exit_code":process.returncode,"stderr":stderr,"intentional_shutdown":True})

    def publish_and_read(self, b2, b3, report2, report3):
        configs=read(self.tree/P1/"fixture.json")["records"]["config"]
        config=next(item["data"] for item in configs if item["id"]=="CONFIG-01")
        path=self.out/"original_Portal_history.sqlite3"
        clock=["2026-12-07T19:59:00Z"]
        store=PortalHistory(path,clock=lambda:instant(clock[0]))
        store.save_draft("P1-W15-DRAFT",{key:config[key] for key in
                         ("account_id","strategy_id","currency","budget","max_order_qty","max_positions")})
        store.activate("CONFIG-01","P1-W15-DRAFT",config["effective_at"])
        start=read(FROZEN_TARGET)["target"]["decision_at"]
        clock[0]=start
        runs={}
        for label, book, pair, release in (("hold",b2,report2,"2026-12-09T14:31:00Z"),
                                            ("next",b3,report3,"2026-12-10T14:31:00Z")):
            run=f"P1-W15-{label}-{book['latest']['ledger_id']}"
            store.start_run(run,book["account_id"],config["strategy_id"],start,
                            source_run_id=book["latest"]["ledger_id"])
            clock[0]=timestamp((instant(pair["report"]["first_input_complete_at"])-timedelta(microseconds=1)).isoformat())
            try:
                store.publish(run,pair["normalized_ledger"],book)
            except ValueError as err:
                assert str(err)=="REPORT_INPUTS_NOT_AVAILABLE"
            else:
                raise AssertionError("report published before its opening/receipt became available")
            assert store.feedback(run,release) is None
            clock[0]=release
            published=store.publish(run,pair["normalized_ledger"],book)
            assert store.publish(run,pair["normalized_ledger"],book)==published
            runs[label]={"run":run,"release":release,"published":published,"book":book,"report":pair["report"]}
        evidence={}
        for process in range(2):
            with self.service(path) as host:
                for label,r in runs.items():
                    cases={"valuation":r["report"]["valuation_as_of"],
                           "one_microsecond_early":timestamp((instant(r["release"])-timedelta(microseconds=1)).isoformat()),
                           "first_available":r["release"]}
                    http={}
                    for key,when in cases.items():
                        url=f"{host}/api/performance/runs/{r['run']}/feedback?"+urlencode({"decision_at":when})
                        with urlopen(url,timeout=5) as res:
                            value=json.load(res)
                        if key=="first_available":
                            assert value["status"]=="available"
                            assert value["feedback"]["report_id"]==r["report"]["report_id"]
                            assert value["feedback"]["scope"]=="synthetic_only"
                            assert value["feedback"]["availability_clock"]=="injected_clock"
                        else:
                            assert value=={"status":"not_yet_available"}
                        http[key]={"decision_at":when,"response":value}
                    with urlopen(f"{host}/api/performance/runs/{r['run']}",timeout=5) as res:
                        history=json.load(res)
                    assert history["original_ledger"]==r["book"] and history["performance"]==r["report"]
                    if process:
                        assert http==evidence[label]["boundary"]
                    else:
                        evidence[label]={"boundary":http,"publication":r["published"]}
        return evidence

    def verify(self):
        assert digest(self.tree/P1/"manifest.json")==MANIFEST
        assert digest(self.market)==digest(ROOT/MARKET)
        self.command("verified_P1_original_frozen_contract",P1/"verify.py",save="P1_contract_receipt.json")
        actual=read(FROZEN_TARGET)
        fixed=write(self.out/"first_pinned_02_target.json",actual)
        tid=actual["target_id"]
        first=self.submit("initial_native_submission",fixed,"day1")
        assert first["status"]=="PENDING"
        if self.baseline:
            self.receive("unmodified_CLI_has_no_open_consumer",tid,"opening-day1",DAY1,expected=2,reason="invalid choice: 'receive-open'")
            assert len(self.rows())==1
            return {"status":"EXPECTED_MISSING_ENTRY","assertion":"native original dispatcher did not have receive-open"}
        seen=self.receive("existing_opening_claim_via_consumer",tid,"opening-day1",DAY1)
        assert seen["status"]=="SEND_CLAIMED"
        assert self.receive("same_day_claim_replay",tid,"opening-day1",DAY1)==seen
        for slice_no in (1,2):
            self.advance(f"first_match_{slice_no}",tid,"match",DAY1,"--slice",slice_no)
        p1=self.advance("first_day_final_cancel",tid,"cancel","2026-12-08T14:31:00Z")
        assert (p1["quantity"],p1["cash"],p1["cumulative_fees"])==("4.000000","959.00","1.00")
        holding,t2=self.candidate("same_target_at_open","day2",DAY2,p1,p1["quantity"])
        provisional=self.submit("day2_same_quantity_decision",holding,"day2")
        assert provisional["status"]=="NO_CHANGE" and provisional["mark_price"] is None
        original=self.rows()
        for label, at in (("early","2026-12-09T14:29:59Z"),("late","2026-12-09T14:30:01Z")):
            self.receive(f"holding_receipt_{label}",t2,f"open-{label}",at,expected=2,
                         reason="OPEN_VALUATION_TIME_MISMATCH")
        assert self.rows()==original
        valued=self.receive("holding_receives_the_frozen_open",t2,"opening-day2",DAY2,save="day2_receive_open.json")
        assert (valued["status"],valued["quantity"],valued["cash"],valued["mark_price"],valued["net_asset_value"],
                valued["decision_at"],valued["cumulative_fees"],valued["fees"],valued["order_quantity"])==(
                "NO_CHANGE","4.000000","959.00","11.00","1003.00",provisional["decision_at"],"1.00","0.00","0.000000")
        assert self.rows()==original+[[valued["event_upper_seq"],"opening-day2","mark-open",None]]
        assert self.engine("reopen_day2_from_new_process","lookup","--target-id",t2)==valued
        assert self.receive("holding_exact_event_replay",t2,"opening-day2",DAY2)==valued
        self.receive("different_event_cannot_duplicate_mark",t2,"other-opening-day2",DAY2,expected=2,
                     reason="OPEN_VALUATION_ALREADY_RECORDED")
        self.receive("event_id_cannot_change_recorded_receipt_time",t2,"opening-day2","2026-12-09T14:30:01Z",
                     expected=2,reason="EVENT_CONTENT_CONFLICT")
        saved2=self.engine("native_history_at_hold_close","history","--account","SIM-ACCOUNT",save="03_hold_book.json")
        report2=self.command("original_04_reports_open_snapshot",REPORT,self.out/"03_hold_book.json",save="04_hold_report.json")
        assert [row["nav"] for row in report2["report"]["valuations"]]==["1000.00","999.00","1003.00"]
        assert report2["report"]["first_input_complete_at"]==timestamp(DAY2)
        assert saved2["events"][-2]["ledger"]==provisional and saved2["events"][-1]["fill"] is None

        stale,_=self.candidate("stale_prior_without_mark","day3",DAY3,provisional,"5.000000","0.75")
        self.submit("next_window_pre_mark_position_refused",stale,"day3",expected=2,reason="STALE_POSITION_SNAPSHOT")
        next_target,t3=self.candidate("from_priced_carry","day3",DAY3,valued,"5.000000","0.75")
        pending=self.submit("next_window_binds_priced_snapshot",next_target,"day3")
        assert pending["position_id"]==valued["ledger_id"]
        assert self.receive("next_session_uses_original_claim",t3,"opening-day3",DAY3)["status"]=="SEND_CLAIMED"
        filled=self.advance("next_session_real_native_match",t3,"match",DAY3,"--slice",1)
        assert (filled["quantity"],filled["cash"],filled["fees"])==("5.000000","949.25","0.75")
        saved3=self.engine("next_session_reopened_history","history","--account","SIM-ACCOUNT",save="03_next_book.json")
        report3=self.command("next_session_04_report",REPORT,self.out/"03_next_book.json",save="04_next_report.json")
        assert [row["nav"] for row in report3["report"]["valuations"]]==["1000.00","999.00","1003.00","994.25"]
        assert saved3["events"][:len(saved2["events"])]==saved2["events"]

        missing=self.out/"missing_open_copy.sqlite3"
        with closing(sqlite3.connect(self.db.resolve().as_uri()+"?mode=ro",uri=True)) as src, closing(sqlite3.connect(missing)) as dst:
            src.backup(dst)
        no_price,t4=self.candidate("halted_hold","day4-halted",DAY4,filled,filled["quantity"])
        halt_state=self.submit("same_positive_holding_no_quote",no_price,"day4-halted",db=missing)
        assert halt_state["mark_price"] is None
        no_quote_rows=self.rows(missing)
        self.receive("missing_quote_refuses_without_writes",t4,"opening-day4",DAY4,db=missing,expected=2,
                     reason="OPEN_VALUATION_QUOTE_UNAVAILABLE")
        assert self.rows(missing)==no_quote_rows
        assert self.engine("missing_quote_keeps_same_state_after_reopen","lookup","--target-id",t4,db=missing)==halt_state

        original_risk={}
        for context, status in (("day1-gap","PRICE_OUT_OF_BOUNDS"),("day1-risk","RISK_RECHECK_REJECT")):
            path=self.out/f"{context}.sqlite3"
            self.submit("submit_"+context,fixed,context,db=path)
            receipt=self.receive("unchanged_claim_protection_"+context,tid,"opening-context-"+context,DAY1,db=path)
            assert receipt["status"]==status and receipt["filled_quantity"]=="0.000000" and receipt["reserved_cash"]=="0.00"
            original_risk[context]=status
        portal=self.publish_and_read(saved2,saved3,report2,report3)
        for db in (self.db,missing,self.out/"original_Portal_history.sqlite3"):
            with closing(sqlite3.connect(db.resolve().as_uri()+"?mode=ro",uri=True)) as conn:
                assert conn.execute("PRAGMA integrity_check").fetchall()==[("ok",)]
                assert not conn.execute("PRAGMA foreign_key_check").fetchall()
        return {"status":"PASS","scope":"synthetic_only","fixture_sha256":self.market_sha,"mark":valued,
                "mark_row":self.rows()[len(original)], "after_mark_report":report2["report"],
                "next_session_receipt":filled,"next_session_report":report3["report"],
                "original_claim_guards":original_risk, "late_reception_and_missing_quote_no_ledger_change":True,
                "reopened_Portal_and_opening_receipt":True,"Portal_publication_clock":"injected_P1_scenario_clock",
                "Portal_feedback_before_and_at_release":portal,"readback_SQLite_integrity":"ok"}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--tree",type=Path,required=True)
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--baseline",action="store_true")
    args=p.parse_args()
    tree,out=args.tree.resolve(),args.out.resolve()
    assert tree.is_relative_to(HERE) and out.is_relative_to(HERE) and not out.exists()
    out.mkdir()
    check=Verify(tree,out,args.baseline)
    original=[ROOT/ENGINE,ROOT/MARKET,ROOT/REPORT,ROOT/PORTAL_API,ROOT/P1/"manifest.json",ROOT/P1/"fixture.json",
              FROZEN_TARGET,ROOT/WORK/"portal/history.py",ROOT/WORK/"execution/for_04.py"]
    hashes={str(f):digest(f) for f in original}
    result=check.verify()
    assert hashes=={str(f):digest(f) for f in original}
    result.update(input_sha256_before_after=hashes,commands=check.logs,
        child_exit_counts=dict(Counter(row["exit_code"] for row in check.logs)),
        verified_at_melbourne=datetime.now(ZoneInfo("Australia/Melbourne")).isoformat())
    write(out/"verification.json",result)
    print(json.dumps({"status":result["status"],"child_exit_counts":result["child_exit_counts"],
                      "verification":str(out/"verification.json")},ensure_ascii=False))


if __name__=="__main__":
    main()
