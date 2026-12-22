"""Reproduce the admitted ordinary exit, 04 report and original stock regressions."""
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from hashlib import sha256
from pathlib import Path
import json
import sqlite3
import subprocess
import sys

here=Path(__file__).resolve().parent
wave=here.parent
lanes=wave.parents[1]
root=lanes.parents[2]
core=root/"03_风控与交易执行/V1.2自有模拟"
portal=root/"05_数据与运行支撑/Investment_OS_2.0"
sys.path[:0]=[str(core),str(lanes.parent/"V1.2中控联调"),str(portal)]
from historical_03_to_04 import report_inputs, build_report, verify
from historical_portfolio import events_for, load_book

def load(path):
    return json.loads(path.read_bytes())

def digest(path):
    return sha256(path.read_bytes()).hexdigest()

out=here/("recheck-"+datetime.now(timezone.utc).strftime("%H%M%S%f"))
out.mkdir()
native=out/"ordinary.sqlite3"
source=wave/"accepted"
packet=source/"SMTX_03_packet.json"
protected={path:digest(path) for path in (source/"ledger.sqlite3",core/"historical_merger_registry.json",packet)}
calls=[]

def cli(name,args,expected=0,message=None):
    argv=[sys.executable,"-B",str(core/args[0]),*map(str,args[1:])]
    p=subprocess.run(argv,cwd=root,text=True,capture_output=True,timeout=20)
    assert p.returncode==expected and (message is None or p.stderr.strip()==message),(name,p.stderr)
    calls.append({"check":name,"exit":expected,"script":args[0],"reason":p.stderr.strip()})
    return json.loads(p.stdout) if expected==0 else None

def ordinary(name,operation,path=packet,target=native,expected=0):
    return cli(name,["historical_slot_exit.py",operation,"--packet",path,"--db",target],
               expected,"FROZEN_SLOT_EXIT_NOT_REGISTERED" if expected else None)

actual=ordinary("canonical_replay","replay")
seal=digest(native)
assert ordinary("idempotent","replay")==actual
assert ordinary("new_process_reopen","read")==actual
assert actual==load(source/"SMTX_03_book.json") and digest(native)==seal
with sqlite3.connect(native.as_uri()+"?mode=ro&immutable=1",uri=True) as db:
    assert db.execute("PRAGMA quick_check").fetchone()==("ok",)
    assert db.execute("SELECT count(*) FROM portfolio_runs").fetchone()==(1,)
    assert db.execute("SELECT count(*) FROM portfolio_events").fetchone()==(4,)
with localcontext() as context:
    context.prec=48
    assert verify(actual)==2
    last=actual["events"][-1]
    evidence=load(packet)["seat"]
    sale=last["fills"][0]
    assert Decimal(sale["quantity"])==Decimal(evidence["modeled_quantity"])
    assert Decimal(last["cash"])==Decimal(evidence["residual_cash_after_buy"])+Decimal(sale["notional"])-Decimal(sale["fee"])
    assert last["positions"]=={} and not last.get("cash_receivables")
    inputs=report_inputs(actual,load(source/"run_metadata.json")["local_04_input_complete_at"])
    assert inputs==load(source/"SMTX_04_input.json")
    report=build_report(inputs)
assert report==load(source/"SMTX_04_report.json") and report["net_return_pct"]=="2.68000000"
assert report["benchmarks"]["eligible_universe_equal_weight"]["status"]=="missing"
reject=out/"must_not_create.sqlite3"
for src in sorted((source/"reject").glob("*.json")):
    ordinary("reject_"+src.stem,"replay",src,reject,2)
    if src.stem in {"CFBI","SYNC","HMSY"}:
        cli("merger_reject_"+src.stem,["historical_merger_cli.py","replay","--packet",src,"--db",reject],
            2,"CASH_MERGER_PACKET_NOT_REGISTERED")
assert not reject.exists() and digest(native)==seal
ordinary("reject_resealed_book","read",packet,source/"reject/rewritten_chain.sqlite3",2)
base=reopened=0
for week in ("wave25","wave26"):
    prior=wave.parent/week/"accepted"
    prior_db=prior/"ledger.sqlite3"
    before=digest(prior_db)
    for case in load(prior/"verification.json")["cases"]:
        ticker=case["ticker"]
        archived=load(prior/ticker/"03_book.json")
        assert load_book(prior_db,archived["run_id"])==archived and verify(archived)==1
        reopened+=1
    assert digest(prior_db)==before
obligations=load(lanes/"selection/wave21/comparison.json")["original_strategy_reports"]
for old in obligations.values():
    p=Path(old["source_book_ref"]["path"])
    book=load(p)
    assert digest(p)==old["source_book_ref"]["sha256"]
    assert events_for(load(p.with_name("03_packet.json")))==book["events"] and verify(book)==old["fills"]
    base+=old["fills"]
assert reopened==15 and base==91
assert all(digest(p)==sha for p,sha in protected.items())
result={"status":"PASS_CANONICAL_03_04_ORDINARY_SLOT_EXIT","at":datetime.now(timezone.utc).isoformat(),
        "sample":"202102/SHARADAR:196081","native_calls":calls,"old_merger_book_reads":reopened,"old_strategy_fills":base,
        "replayed_book":actual["run_id"],"report":report["report_id"],"reported_return":report["net_return_pct"],
        "formal_pool_labels_added":0,"actual_trade_or_cash_confirmed":0}
(here/"CANONICAL_READBACK.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
print("PASS",len(calls),reopened,base)
