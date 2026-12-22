"""Verify the canonical MCACU replay plus strict preservation of prior research."""
from datetime import datetime,timezone
from decimal import Decimal, localcontext
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
import json
import sqlite3
import subprocess
import sys

out=Path(__file__).resolve().parent
wave=out.parent
lanes=wave.parents[1]
root=lanes.parents[2]
core=root/"03_风控与交易执行/V1.2自有模拟"
adapter=lanes.parent/"V1.2中控联调"
portal=root/"05_数据与运行支撑/Investment_OS_2.0"
sys.path[:0]=[str(core),str(adapter),str(portal)]
import historical_03_to_04 as performance
from historical_portfolio import events_for, load_book

def load(path):
    return json.loads(path.read_bytes())

def sha(path):
    return sha256(path.read_bytes()).hexdigest()

source=wave/"accepted"
stage=out/("replay_"+datetime.now(timezone.utc).strftime("%H%M%S%f"))
stage.mkdir()
db=stage/"claims.sqlite3"
missing=stage/"no_rejected_writes.sqlite3"
cli=core/"historical_unit_claim.py"
calls, books = [], []
for recorded in load(source/"native_commands.json"):
    _,_,script,action,packet_flag,packet,db_flag,_=recorded["argv"]
    assert Path(script).name==cli.name and (packet_flag,db_flag)==("--packet","--db")
    expected,message=recorded["exit_code"],recorded["stderr"]
    target=db if expected==0 or action=="read" else missing
    cmd=[sys.executable,"-B",str(cli),action,"--packet",packet,"--db",str(target)]
    exited=subprocess.run(cmd,cwd=root,capture_output=True,text=True,timeout=15)
    assert exited.returncode==expected and exited.stderr.strip()==message,(packet,exited.stderr)
    calls.append({"name":Path(packet).stem,"action":action,"exit":expected,"stderr":message})
    if expected==0:
        books.append(json.loads(exited.stdout))
assert not missing.exists()
frozen=load(source/"MCACU_03_book.json")
assert len(calls)==19 and len(books)==3 and all(x==frozen for x in books)
assert sum(c["exit"]==2 for c in calls)==16
native_sha=sha(db)
with sqlite3.connect(db.as_uri()+"?mode=ro&immutable=1",uri=True) as sql:
    assert sql.execute("PRAGMA quick_check").fetchone()==("ok",)
    assert sql.execute("SELECT count(*) FROM portfolio_runs").fetchone()==(1,)
    assert sql.execute("SELECT count(*) FROM portfolio_events").fetchone()==(3,)
terminal=frozen["events"][-1]
opening=frozen["events"][1]
claim=terminal["unit_claim"]
prospective=Fraction(opening["fills"][0]["quantity"])*Fraction(11,10)
assert terminal["kind"]=="unit_claim_valuation" and not terminal.get("fills")
assert terminal["positions"]=={claim["instrument_id"]:"0.0301004"}
assert Fraction(claim["common_equivalent"])+Fraction(claim["right_equivalent"])==prospective
assert all(claim[k] is None for k in ("fractional_delivery_at","actual_cash_at","successor_sellable_at"))
assert not terminal.get("cash_receivables")
assert prospective*Fraction(terminal["marks"][claim["instrument_id"]])+Fraction(terminal["cash"])==Fraction(terminal["nav_exact"])
prior_input=load(source/"MCACU_04_input.json")
with localcontext() as ctx:
    ctx.prec=48
    assert performance.verify(frozen)==1
    fed=performance.report_inputs(frozen, prior_input["valuations"][0]["available_at"])
    assert fed==prior_input
    report=performance.build_report(fed)
assert report==load(source/"MCACU_04_report.json")
assert report["execution_assumptions"]["portfolio_benchmark_admission"] is False
assert report["benchmarks"]["eligible_universe_equal_weight"]["status"]=="missing"
inputs=load(lanes/"selection/wave21/comparison.json")["original_strategy_reports"]
ordinary=reopened=0
for old in inputs.values():
    path=Path(old["source_book_ref"]["path"])
    official=load(path)
    assert sha(path)==old["source_book_ref"]["sha256"]
    assert events_for(load(path.with_name("03_packet.json")))==official["events"]
    assert performance.verify(official)==old["fills"]
    ordinary+=old["fills"]
for old_wave in ("wave25","wave26"):
    folder=wave.parent/old_wave/"accepted"
    archived=folder/"ledger.sqlite3"
    before=sha(archived)
    for case in load(folder/"verification.json")["cases"]:
        file=folder/case["ticker"]/"03_book.json"
        book=load(file)
        assert load_book(archived,book["run_id"])==book
        assert performance.verify(book)==1
        reopened+=1
    assert sha(archived)==before
smtx=wave.parent/"wave27/accepted"
smtx_book=load(smtx/"SMTX_03_book.json")
with localcontext() as context:
    context.prec = 48
    assert load_book(smtx/"ledger.sqlite3",smtx_book["run_id"])==smtx_book and performance.verify(smtx_book)==2
passed={"status":"PASS_CANONICAL_03_04_CONDITIONAL_UNIT_VALUATION","at":datetime.now(timezone.utc).isoformat(),
        "case":"MCACU","run_id":frozen["run_id"],"report_id":report["report_id"],"native_calls":calls,
        "archived_provenance":"no_redemption_and_pro_rata_before_account_rounding",
        "formal_pool_admitted":False,"actual_broker_delivery_or_cash":None,
        "prior_merger_reads":reopened,"prior_original_strategy_fills":ordinary,"smtx_fills":2,"sqlite_sha256":native_sha}
assert reopened==15 and ordinary==91 and sha(db)==native_sha
(out/"CANONICAL_READBACK.json").write_text(json.dumps(passed,ensure_ascii=False,indent=2)+"\n")
print("PASS",len(calls),reopened,ordinary)
