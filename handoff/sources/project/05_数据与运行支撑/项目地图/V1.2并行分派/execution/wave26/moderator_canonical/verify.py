"""Reopen nine Q1 merger research books through the canonical 03/04 code."""
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from hashlib import sha256
from pathlib import Path
import json
import shutil
import sqlite3
import subprocess
import sys

out = Path(__file__).resolve().parent
wave = out.parent
lanes = wave.parents[1]
project = lanes.parents[2]
original = project / "03_风控与交易执行/V1.2自有模拟"
prior = wave.parent / "wave25/accepted"
adapter = lanes.parent / "V1.2中控联调"
portal = project / "05_数据与运行支撑/Investment_OS_2.0"
sys.path[:0] = [str(original),str(adapter),str(portal)]

from historical_03_to_04 import build_report, report_inputs, verify
from historical_portfolio import events_for


def load(path):
    return json.loads(path.read_bytes())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


mode, = sys.argv[1:]
assert mode in ("isolated", "canonical")
stage = out / mode
stage.mkdir()
before = load(wave / "registry_before.json")
increment = load(wave / "registry_increment.json")
registry = original / "historical_merger_registry.json"
started = digest(registry)
assert len(before) == 6 and len(increment) == 9 and not before.keys() & increment.keys()
if mode == "isolated":
    assert load(registry) == before
    runtime = stage / "runtime"
    runtime.mkdir()
    for name in sorted((wave / "mirror").glob("*.py")):
        shutil.copyfile(original / name.name, runtime / name.name)
    shutil.copyfile(wave / "mirror/historical_merger_registry.json", runtime / registry.name)
else:
    runtime = original
assert load(runtime / registry.name) == before | increment
new_cases = load(wave / "accepted/verification.json")["cases"]
prior_cases = load(prior / "verification.json")["cases"]
db = stage / "ledger.sqlite3"
calls, proofs = [], []


def cli(name, action, path, target, expected=0):
    args = [sys.executable,"-B",str(runtime/"historical_merger_cli.py"),
            action,"--packet",str(path),"--db",str(target)]
    p = subprocess.run(args, cwd=project, text=True, capture_output=True, timeout=20)
    assert p.returncode == expected, (name,p.stderr)
    calls.append({"case":name,"operation":action,"exit":p.returncode,
                  "packet_sha256":digest(path),"reason":p.stderr.strip()})
    if expected == 2:
        assert p.stderr.strip() == "CASH_MERGER_PACKET_NOT_REGISTERED"
        return None
    return json.loads(p.stdout)


for case in new_cases:
    ticker=case["ticker"]
    paths=wave/"accepted"/ticker
    packet=load(paths/"03_packet.json")
    expiry=packet["evidence"]["completion_evidence_available_by"]
    assert datetime.fromisoformat(expiry) < datetime.fromisoformat(packet["seat"]["exit_at"])
    built=cli(ticker,"replay",paths/"03_packet.json",db)
    snap=digest(db)
    assert cli(ticker,"replay",paths/"03_packet.json",db)==built
    assert cli(ticker,"read",paths/"03_packet.json",db)==built and digest(db)==snap
    assert built==load(paths/"03_book.json") and verify(built)==1
    with localcontext() as ctx:
        ctx.prec=48
        due=Decimal(packet["evidence"]["usd_per_share"])*Decimal(packet["seat"]["modeled_quantity"])
        last=built["events"][-1]
        assert Decimal(last["cash_receivables_total"])==due and not last["positions"]
        assert Decimal(last["nav_exact"])==Decimal(last["cash"])+due
        assert all(Decimal(event["merger_posting"]["cash_credit"])==0 for event in built["events"]
                   if "merger_posting" in event)
        archived=load(paths/"04_input.json")
        current_input=report_inputs(built,load(wave/"accepted/verification.json")["local_04_available_at"])
        assert current_input==archived
        report=build_report(current_input)
        assert report==load(paths/"04_report.json")
        assert report["source_ledger_id"]==last["ledger_id"]
        assert report["benchmarks"]["eligible_universe_equal_weight"]["status"]=="missing"
    proofs.append({"ticker":ticker,"run":built["run_id"],"report":report["report_id"],
                   "settled_cash_credit":0,"strict_same_pool_status":"missing"})

prior_db=prior/"ledger.sqlite3"
prior_hash=digest(prior_db)
for case in prior_cases:
    ticker=case["ticker"]
    path=prior/ticker
    assert cli(ticker,"read",path/"03_packet.json",prior_db)==load(path/"03_book.json")
assert digest(prior_db)==prior_hash
snap=digest(db)
for forged in sorted((wave/"accepted/rejected").glob("*.json")):
    closed=stage/"must_not_create.sqlite3"
    cli(forged.stem,"replay",forged,closed,2)
    cli(forged.stem,"read",forged,db,2)
    assert not closed.exists() and digest(db)==snap
with sqlite3.connect(db.as_uri()+"?mode=ro&immutable=1",uri=True) as conn:
    assert conn.execute("PRAGMA quick_check").fetchone()==("ok",)
    assert conn.execute("SELECT count(*) FROM portfolio_runs").fetchone()==(9,)
    assert conn.execute("SELECT count(*) FROM portfolio_events").fetchone()==(36,)
stock_fills=0
summary=load(lanes/"selection/wave21/comparison.json")
for item in summary["original_strategy_reports"].values():
    path=Path(item["source_book_ref"]["path"])
    book=load(path)
    assert digest(path)==item["source_book_ref"]["sha256"]
    assert events_for(load(path.with_name("03_packet.json")))==book["events"]
    assert verify(book)==item["fills"]
    stock_fills+=item["fills"]
assert stock_fills==91 and digest(registry)==started
result={"status":"PASS","isolated":mode=="isolated","checked_at":datetime.now(timezone.utc).isoformat(),
        "additional_cases":proofs,"prior_cases":len(prior_cases),"old_stock_fills":stock_fills,
        "original_registry_sha256":started,"run_registry_sha256":digest(runtime/registry.name),
        "native_calls":calls,"ledger_events":36,"formal_same_pool_added":0}
(stage/"verification.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
print("PASS",mode,len(proofs),len(prior_cases),len(calls),stock_fills)
