"""Regression cases for the original native P1 report and continuous opening settlement."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import select
from shutil import copyfile
import sqlite3
import subprocess
import sys
import unittest


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
MAP = Path("05_数据与运行支撑/项目地图")
WORK = MAP / "V1.2并行分派"
FIXTURE = HERE.parent / "wave13/moderator_recheck"
OPEN_TWO = "2026-12-09T14:30:00Z"
OPEN_THREE = "2026-12-10T14:30:00Z"
P1_REPORT = MAP / "V1.2_P2固定样例联验/replay.py"
P1_NATIVE = Path("03_风控与交易执行/V1.2自有模拟/paper_ledger.py")
EXEC = WORK / "execution/continuous_paper.py"
EXPORT = WORK / "execution/for_04.py"
REPORT = MAP / "V1.2中控联调/continuous_report.py"
tree = out = None


def read(path):
    return json.loads(path.read_bytes())


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2)+"\n")
    return path


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def native_id(value):
    return sha256(json.dumps(value,sort_keys=True,separators=(",",":")).encode()).hexdigest()


def invoke_at(base, program, *args):
    return subprocess.run([sys.executable,"-B",str(base/program),*map(str,args)],cwd=base,
                          capture_output=True,text=True,timeout=12)


def invoke(program, *args):
    return invoke_at(tree,program,*args)


def book_events(path):
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as db:
        return [(seq,kind,fill) for seq,kind,fill in db.execute(
            "SELECT seq,kind,fill_id FROM execution_event ORDER BY seq")]


class ReportFromP1(unittest.TestCase):
    def setUp(self):
        self.ledger=read(FIXTURE/"race_withdraw_lookup.json")
        self.manifest=self.ledger["manifest_sha256"]

    def report(self, path):
        return invoke(P1_REPORT,"report-from-03","--manifest-sha256",self.manifest,"--ledger",path)

    def test_flat_withdrawal_with_and_without_open_mark(self):
        result=self.report(FIXTURE/"race_withdraw_lookup.json")
        self.assertEqual(result.returncode,0,result.stderr)
        valuation=json.loads(result.stdout)
        self.assertEqual([valuation[k] for k in ("opening_nav","closing_nav","fees","net_return_pct")],
                         ["1000.00","1000.00","0.00","0.00"])
        self.assertEqual(valuation["valuation_as_of"],self.ledger["as_of"])
        tid=self.ledger["target_id"]
        pre_open=invoke(P1_NATIVE,"--db",FIXTURE/"revision_cancel.sqlite3","lookup","--target-id",tid)
        self.assertEqual(pre_open.returncode,0,pre_open.stderr)
        raw=json.loads(pre_open.stdout)
        self.assertIsNone(raw["mark_price"])
        first=save(out/"original_pre_open_withdrawal.json",raw)
        no_mark=self.report(first)
        self.assertEqual(no_mark.returncode,0,no_mark.stderr)
        zero=json.loads(no_mark.stdout)
        self.assertEqual(zero["closing_nav"],"1000.00")
        self.assertEqual(zero["valuation_as_of"],"2026-12-07T21:14:00Z")
        save(out/"zero_value_after_withdrawal.json",zero)
        card=FIXTURE/"01_original.json"
        history=out/"withdrawal_history.sqlite3"
        publish=invoke(P1_REPORT,"publish-from-03","--manifest-sha256",self.manifest,"--db",history,
                      "--report",out/"zero_value_after_withdrawal.json","--ledger",first,"--card",card)
        self.assertEqual(publish.returncode,0,publish.stderr)
        run_id=json.loads(publish.stdout)["run_id"]
        reopened=invoke(P1_REPORT,"history","--db",history,"--run-id",run_id)
        self.assertEqual(reopened.returncode,0,reopened.stderr)
        self.assertEqual(json.loads(reopened.stdout)["original_ledger"],raw)

    def test_unsettled_or_nonflat_withdrawal_remains_rejected(self):
        bad=read(FIXTURE/"race_claim_lookup.json")
        result=self.report(FIXTURE/"race_claim_lookup.json")
        self.assertEqual(result.returncode,1)
        self.assertIn("LEDGER_NOT_SETTLED",result.stderr)
        for field, value in (("quantity","1.000000"),("reserved_quantity","1.000000"),
                             ("reserved_cash","0.01"),("fees","0.01"),("cash","999.00"),
                             ("instrument_id","SIM-US-002")):
            with self.subTest(field=field):
                suspect={k:v for k,v in self.ledger.items() if k!="ledger_id"}
                suspect[field]=value
                result=self.report(save(out/f"anomalous_withdrawal_{field}.json",
                                        {**suspect,"ledger_id":native_id(suspect)}))
                self.assertEqual(result.returncode,1)
                self.assertIn("WITHDRAWAL_LEDGER_MISMATCH" if field not in {"reserved_quantity","reserved_cash"}
                              else "LEDGER_NOT_SETTLED",result.stderr)
        self.assertEqual(bad["status"],"QUERY_ORIGINAL")

    def test_original_partial_close_still_matches(self):
        result=self.report(FIXTURE/"03_p1_claim_then_withdraw_closed.json")
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout),read(FIXTURE/"04_p1_legacy_report.json"))


class ContinuousOpenMark(unittest.TestCase):
    def setUp(self):
        self.db=out/f"{self._testMethodName}.sqlite3"
        copyfile(FIXTURE/"unpriced_hold_observation.sqlite3",self.db)
        self.target=read(FIXTURE/"hold_target.json")
        self.target_id=self.target["target_id"]
        self.market=tree/WORK/"execution/market_fixture.json"

    def cli(self,*args):
        return invoke(EXEC,"--db",self.db,*args)

    def advance(self,kind,event,when=OPEN_TWO,target=None):
        return self.cli("advance","--target-id",target or self.target_id,"--kind",kind,
                        "--event-id",event,"--at",when)

    def passed(self,p):
        self.assertEqual(p.returncode,0,p.stderr)
        return json.loads(p.stdout)

    def rejected(self,p,reason):
        self.assertEqual(p.returncode,2,p.stderr)
        self.assertIn(reason,p.stderr)

    def history(self):
        return self.passed(self.cli("history","--account","SIM-ACCOUNT"))

    def submit(self,target,context):
        return self.cli("submit","--target",target,"--market",self.market,"--market-sha256",digest(self.market),
                        "--context",context)

    def bridged_target(self,label,prior,template=FIXTURE/"next_open_target.json",**changes):
        raw=read(template)["target"]
        payload={**raw,"position_id":prior["ledger_id"],**changes}
        return save(out/(label+".json"),{"status":"TARGET","target":payload,"target_id":native_id(payload)})

    def test_mark_at_open_retains_the_decision_and_yields_valued_report(self):
        before=self.history()
        original=before["latest"]
        self.assertIsNone(original["mark_price"])
        mark=self.passed(self.advance("mark-open","day2-first-mark"))
        self.assertEqual([mark[k] for k in ("status","quantity","cash","mark_price","net_asset_value","fees","reserved_cash",
                                            "order_quantity","filled_quantity","reserved_quantity","mark_as_of")],
                         ["NO_CHANGE","4.000000","959.00","11.00","1003.00","0.00","0.00","0.000000","0.000000","0.000000",OPEN_TWO])
        self.assertEqual(mark["as_of"],OPEN_TWO)
        self.assertEqual(mark["decision_at"],original["decision_at"])
        history=self.history()
        self.assertEqual(history["events"][:-1],before["events"])
        self.assertEqual(history["events"][-1]["kind"],"mark-open")
        self.assertIsNone(history["events"][-1]["fill"])
        self.assertEqual(history["periods"],[before["periods"][0],mark])
        path=save(out/"marked_continuous_book.json",history)
        normalized=self.passed(invoke(EXPORT,"export","--ledger",path))
        self.assertEqual(normalized["valuations"][-1]["positions"][0]["mark"]["available_at"],OPEN_TWO)
        report=self.passed(invoke(REPORT,path))["report"]
        self.assertEqual([row["nav"] for row in report["valuations"]],["1000.00","999.00","1003.00"])
        self.assertEqual(report["fees"],"1.00")
        self.assertEqual(report["event_upper_seq"],mark["event_upper_seq"])
        save(out/"continuous_04_marked_report.json",report)

    def test_time_risk_and_competing_same_day_attempts(self):
        original=self.history()["latest"]
        initial=book_events(self.db)
        self.rejected(self.advance("mark-open","too-early","2026-12-09T14:29:59Z"),"OPEN_VALUATION_TIME_MISMATCH")
        self.rejected(self.advance("mark-open","too-late","2026-12-09T14:30:01Z"),"OPEN_VALUATION_TIME_MISMATCH")
        self.rejected(self.advance("claim","may-not-send"),"INTENT_TERMINAL")
        self.rejected(self.advance("withdraw","cannot-reopen-no-change"),"INTENT_TERMINAL")
        future=self.bridged_target("new_day_before_mark",original)
        self.rejected(self.submit(future,"day3"),"OPEN_VALUATION_PENDING")
        self.assertEqual(book_events(self.db),initial)
        with ThreadPoolExecutor(2) as pool:
            concurrent=list(pool.map(lambda _:self.advance("mark-open","same-id"), range(2)))
        a,b=map(self.passed,concurrent)
        self.assertEqual(a,b)
        self.assertEqual(book_events(self.db),initial+[(a["event_upper_seq"],"mark-open",None)])
        self.rejected(self.advance("mark-open","other-id"),"OPEN_VALUATION_ALREADY_RECORDED")
        competing=self.bridged_target("same_day_changed_target",a,FIXTURE/"hold_target.json",target_quantity="5.000000")
        self.rejected(self.submit(competing,"day2"),"SESSION_ALREADY_PROCESSED")
        self.rejected(self.submit(future,"day3"),"STALE_POSITION_SNAPSHOT")
        newer=self.bridged_target("new_day_after_mark",a)
        self.assertEqual(self.passed(self.submit(newer,"day3"))["position_id"],a["ledger_id"])
        self.assertEqual(self.passed(self.advance("mark-open","same-id")),a)

    def test_original_legacy_mark_attempt_after_later_period_is_rejected(self):
        prior=self.history()["latest"]
        future=self.bridged_target("legacy_preexisting_later_period",prior)
        unpatched=invoke_at(ROOT,EXEC,"--db",self.db,"submit","--target",future,"--market",ROOT/WORK/"execution/market_fixture.json",
                           "--market-sha256",digest(self.market),"--context","day3")
        self.assertEqual(unpatched.returncode,0,unpatched.stderr)
        before=book_events(self.db)
        self.rejected(self.advance("mark-open","stale-old-session"),"OPEN_VALUATION_STALE")
        self.assertEqual(book_events(self.db),before)

    def test_no_quote_still_blocks_mark_without_cash_or_order_updates(self):
        copyfile(FIXTURE/"continued_grid.sqlite3",self.db)
        prior=self.history()["latest"]
        halted=self.bridged_target("halted_same_position",prior,target_quantity=prior["quantity"],
                                   decision_at="2026-12-11T14:00:00Z",earliest_execution_at="2026-12-11T14:30:00Z",
                                   expires_at="2026-12-11T20:00:00Z",market_context_id="day4-halted")
        state=self.passed(self.submit(halted,"day4-halted"))
        initial=book_events(self.db)
        self.rejected(self.advance("mark-open","no-market-mark","2026-12-11T14:30:00Z",state["target_id"]),
                      "OPEN_VALUATION_QUOTE_UNAVAILABLE")
        self.assertEqual(self.history()["latest"],state)
        self.assertEqual(book_events(self.db),initial)

    def test_fresh_hold_two_native_writers_only_record_one_open_mark(self):
        copyfile(FIXTURE/"continued_grid.sqlite3",self.db)
        prior=self.history()["latest"]
        at="2026-12-11T14:30:00Z"
        next_day=self.bridged_target("fresh_same_quantity",prior,target_quantity=prior["quantity"],
                    decision_at="2026-12-11T14:00:00Z",earliest_execution_at=at,
                    expires_at="2026-12-11T20:00:00Z",market_context_id="day4")
        state=self.passed(self.submit(next_day,"day4"))
        self.assertIsNone(state["mark_price"])
        self.assertEqual(state["order_quantity"],"0.000000")
        initial=book_events(self.db)
        trace = """
import runpy, sqlite3, sys
connect = sqlite3.connect
def observed(*args, **kwargs):
    db = connect(*args, **kwargs)
    db.set_trace_callback(lambda sql: print("BEGIN_ATTEMPT", flush=True)
                          if sql == "BEGIN IMMEDIATE" else None)
    return db
sqlite3.connect = observed
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""
        children=[]
        try:
            with closing(sqlite3.connect(self.db)) as lock:
                lock.execute("BEGIN IMMEDIATE")
                for event in ("mark-concurrent-a","mark-concurrent-b"):
                    cmd=[sys.executable,"-B","-c",trace,str(tree/EXEC),"--db",str(self.db),"advance","--target-id",
                         state["target_id"],"--kind","mark-open","--event-id",event,"--at",at]
                    p=subprocess.Popen(cmd,cwd=tree,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
                    children.append(p)
                for p in children:
                    ready,_,_=select.select([p.stdout],[],[],5)
                    self.assertTrue(ready)
                    self.assertEqual(p.stdout.readline().strip(),"BEGIN_ATTEMPT")
                    self.assertIsNone(p.poll())
                self.assertEqual(book_events(self.db),initial)
                lock.commit()
            results=[(p.returncode,stdout,stderr) for p in children for stdout,stderr in [p.communicate(timeout=8)]]
        finally:
            for p in children:
                if p.poll() is None:
                    p.kill()
                    p.communicate(timeout=6)
        self.assertEqual(sorted(code for code,_,_ in results),[0,2])
        self.assertIn("OPEN_VALUATION_ALREADY_RECORDED",next(err for code,_,err in results if code==2))
        snapshot=json.loads(next(std for code,std,_ in results if code==0))
        self.assertEqual(book_events(self.db),initial+[(snapshot["event_upper_seq"],"mark-open",None)])
        self.assertEqual(snapshot["net_asset_value"],"1009.25")
        self.assertEqual(snapshot["cumulative_fees"],state["cumulative_fees"])
        save(out/"fresh_hold_concurrency.json",{"native_begin_attempts":2,"exit_codes":[code for code,_,_ in results],
                                               "confirmed_event":snapshot})


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--tree",required=True,type=Path)
    parser.add_argument("--out",required=True,type=Path)
    run,tests=parser.parse_known_args()
    tree,out=run.tree.resolve(),run.out.resolve()
    assert tree.is_relative_to(HERE) and out.is_relative_to(HERE) and not out.exists()
    out.mkdir()
    unittest.main(argv=[sys.argv[0],*tests],verbosity=2)
