"""Run the normal policy, historical replay and report CLIs in a disposable project mirror."""
from argparse import ArgumentParser
from contextlib import closing
from datetime import datetime, timezone
from hashlib import file_digest
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

from test_grants import HERE, PROJECT, LANES, PORTAL, DOMAIN

NATIVE = Path("03_风控与交易执行/V1.2自有模拟")
CONTROL = LANES.parent / "V1.2中控联调"
STOCK = CONTROL / "portal_canonical_acceptance/admitted_history_readback_v2"
ACTUAL_SPY = LANES / "assets/wave12/verified_01/same_cut_evidence.json"
WAVE15 = LANES / "assets/wave15"


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def stage(root):
    hashes = {}
    def copy(rel):
        src, dst = PROJECT / rel, root / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        hashes[str(rel)] = sha(src)
        shutil.copyfile(src, dst)
        assert sha(dst) == hashes[str(rel)]
    for group in (PORTAL / "domains", NATIVE):
        for path in (PROJECT / group).rglob("*"):
            if path.is_file() and "__pycache__" not in path.parts:
                copy(path.relative_to(PROJECT))
    for rel in (LANES / "portal/history.py", LANES / "portal/performance.py",
                LANES / "selection/selection.py", CONTROL / "historical_03_to_04.py",
                STOCK / "state/policies.sqlite3", STOCK / "state/admitted_history.sqlite3",
                STOCK / "Mom12m_report.json", ACTUAL_SPY, WAVE15 / "RESULT.json",
                WAVE15 / "fixtures/positive.json", WAVE15 / "verified_02/positive_02.json"):
        copy(rel)
    for row in read(PROJECT / DOMAIN / "research_packets.json")["packets"].values():
        for name in ("packet", "controller_history_receipt"):
            copy(Path(row[name]["path"]))
    for path in (HERE / "candidate").rglob("*"):
        if not path.is_file():
            continue
        rel = path.relative_to(HERE / "candidate")
        old = HERE / "base" / rel
        dest = root / rel
        if old.is_file():
            assert sha(dest) in {sha(old), sha(path)}
            shutil.copyfile(old, dest)
        elif dest.exists():
            assert sha(dest) == sha(path)
            dest.unlink()
    return hashes


def verify(out):
    out.mkdir()
    root = out / "mirror"
    source = stage(root)
    portal = root / PORTAL
    commands = []

    def run(label, args, *, code=0, why=None, cwd=portal):
        command = [sys.executable, "-B", *map(str,args)]
        proc = subprocess.run(command,cwd=cwd,capture_output=True,text=True,timeout=45)
        assert proc.returncode == code,(label,proc.returncode,proc.stderr,proc.stdout)
        reply = json.loads(proc.stdout)
        if why is not None:
            assert reply.get("reason")==why,(label,reply)
        commands.append({"name":label,"argv":command,"cwd":str(cwd),"exit":proc.returncode,
                         "result":reply.get("reason",reply.get("status","OK"))})
        return reply

    stock = root / STOCK
    stock_receipt = read(stock / "Mom12m_report.json")
    stock_id = stock_receipt["history"]["run"]["source_run_id"]
    stock_read = ("-m","domains.historical_performance.admitted","--state-dir",stock/"state","read",
                  "--source-run-id",stock_id,"--decision-at",datetime.now(timezone.utc).isoformat())
    stock_replay = ("-m","domains.user_config.replay","--policy-db",stock/"state/policies.sqlite3",
                    "read","--run-id",stock_id)
    old_history = run("stock_04_original",stock_read)
    old_book = run("stock_03_original",stock_replay)
    stock_source=old_book["book"]
    stock_publish = ("-m","domains.historical_performance.admitted","--state-dir",stock/"state","publish",
                     "--source-run-id",stock_id,"--event-upper-seq",stock_source["events"][-1]["event_upper_seq"],
                     "--experiment-id",stock_source["config"]["strategy_id"],"--policy-scope","value")
    old_publication = run("stock_04_original_publish",stock_publish)
    db_hashes = {file:sha(file) for file in (stock/"state").glob("*.sqlite3")}
    patch = HERE/"managed-etf-replay.patch"
    subprocess.run(["git","apply","--check",str(patch)],cwd=root,check=True)
    subprocess.run(["git","apply",str(patch)],cwd=root,check=True)
    assert all(sha(root/path.relative_to(HERE/"candidate"))==sha(path)
               for path in (HERE/"candidate").rglob("*") if path.is_file())
    assert read(root/DOMAIN/"etf_research_packets.json")["packets"]=={}
    assert run("stock_04_unchanged",stock_read)==old_history and run("stock_03_unchanged",stock_replay)==old_book
    assert run("stock_04_publish_unchanged",stock_publish)==old_publication

    real = root/ACTUAL_SPY
    actual_03 = ("-m","domains.user_config.replay","--policy-db",stock/"state/policies.sqlite3","start",
                 "--packet",real,"--packet-sha256",sha(real))
    run("real_SPY_etf_default_refusal",(*actual_03,"--policy-scope","etf"),code=2,why="ETF_HISTORICAL_PACKET_NOT_APPROVED")
    run("real_SPY_stock_refusal",(*actual_03,"--policy-scope","value"),code=2,why="HISTORICAL_PACKET_NOT_APPROVED")
    real02 = run("real_SPY_original_02", (PROJECT/LANES/"selection/selection.py","--etf-research-case",
                 "spy-etf-mom12m-202307-historical","--as-of","2023-08-22T13:29:29.500000000Z"),
                 code=2,why="ETF_HISTORICAL_ADMISSION_UNPROVEN",cwd=PROJECT)
    assert real02["analysis_target"] is None
    run("real_SPY_etf_04_default_refusal",("-m","domains.historical_performance.admitted","--state-dir",stock/"state",
        "publish","--source-run-id",sha(real),"--event-upper-seq","0","--experiment-id","spy-20230822",
        "--policy-scope","etf"),code=2,why="ADMITTED_RUN_UNKNOWN")

    local = root / LANES / "assets/wave16/test_only_state"
    local.mkdir(parents=True)
    policies = local/"policies.sqlite3"
    controlled = run("isolation_test_only_policy_and_approval_adapter",(HERE/"test_grants.py",root,policies))
    cases = controlled["cases"]
    policy = controlled["active_test_policy"]
    write(out/"isolated_adapter_receipt.json",controlled)

    cli = ("-m","domains.user_config.replay","--policy-db",policies,"start")
    history = ("-m","domains.historical_performance.admitted","--state-dir",local)
    def start(case, label=None, *, why=None, scope="etf", capital=None, expected=None):
        p=cases[case]
        args=(*cli,"--policy-scope",scope,"--packet",root/p["path"],"--packet-sha256",p["sha256"],
              "--expected-policy-id",expected or policy["config_id"])
        if capital is not None:
            args += ("--capital",capital)
        return run(label or case,args,code=2 if why else 0,why=why)

    # Revise only the expected authority-kind literal in the mirror. The synthetic record may never pass it unmodified.
    implementation = root/DOMAIN/"etf_research.py"
    current = implementation.read_text()
    try:
        implementation.write_text(current.replace('"isolated_test_record"','"verified_user_record"'))
        start("three-periods","synthetic_grant_refused_by_production_authority",why="ETF_USER_APPROVAL_REQUIRED")
    finally:
        implementation.write_text(current)
    for case, reason in (
        ("missing-approval","ETF_USER_APPROVAL_REQUIRED"),("mixed-stock","ETF_ASSET_IDENTITY_MISMATCH"),
        ("late-membership","ETF_MEMBERSHIP_NOT_RECEIVED"),("late-rating","ETF_RATING_NOT_RECEIVED"),
        ("late-quote","ETF_QUOTE_NOT_RECEIVED"),("missing-quote-time","ETF_QUOTE_NOT_RECEIVED"),
        ("withdrawn","ETF_QUOTE_WITHDRAWN"),("expired","ETF_QUOTE_EXPIRED"),("shares","ETF_QUOTE_SIZE_EXCEEDED"),
        ("route","ETF_QUOTE_ROUTE_OR_UNIT_NOT_APPROVED"),("price","ETF_FILL_PRICE_OR_AMOUNT_MISMATCH"),
        ("late-mark","ETF_VALUATION_NOT_RECEIVED"),("wrong-policy","ETF_APPROVED_POLICY_VERSION_MISMATCH"),
        ("wrong-session","ETF_HISTORICAL_SESSION_CUT_INVALID"),("late-target","ETF_TARGET_RECEIPT_CLOCK_INVALID"),
        ("bad-share-basis","ETF_QUOTE_ROUTE_OR_UNIT_NOT_APPROVED"),("wrong-clock","INPUT_OR_NATIVE_ERROR")):
        reply = start(case,why=reason)
        if case=="wrong-clock":
            assert reply["evidence"]["error"]=="HISTORICAL_TARGET_CLOCK_MISMATCH"
    start("one-period","capital_over_user_approval",why="ETF_APPROVED_CAPITAL_EXCEEDED")
    start("three-periods","ETF_never_falls_through_stock_catalog",scope="value",why="HISTORICAL_PACKET_NOT_APPROVED")
    start("three-periods","policy_wrong_expected_version",expected="policy-mismatch",why="POLICY_VERSION_CHANGED")
    bad = root/cases["three-periods"]["path"]
    body = bad.read_bytes()
    try:
        bad.write_bytes(body+b" ")
        start("three-periods","changed_packet_refused",why="PACKET_SHA256_MISMATCH")
    finally:
        bad.write_bytes(body)
    with closing(sqlite3.connect(policies.as_uri()+"?mode=ro",uri=True)) as conn:
        assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name='portfolio_runs'").fetchall()

    summaries = {}
    for case, cap, count, nav, fee in (("three-periods",None,8,"1015.73","4.52"),
                                        ("one-period","400.00",4,"401.49","1.51")):
        first=start(case,capital=cap)
        second=start(case,case+"_repeat",capital=cap)
        assert first["status"]==second["status"]=="accepted" and not first["replayed"] and second["replayed"]
        assert first["admission"]==second["admission"]
        run_id=first["admission"]["run_id"]
        response=run(case+"_03_read",("-m","domains.user_config.replay","--policy-db",policies,"read","--run-id",run_id))
        events=response["book"]["events"]
        assert len(events)==count
        assert [row["kind"] for row in events if row["kind"]=="liquidate"]==["liquidate"]
        if case=="three-periods":
            postings=[p for row in events for p in row.get("dividend_postings",[])]
            assert [p["stage"] for p in postings]==["accrue","pay"] and postings[1]["cash_credit"]=="11.25"
        else:
            assert not any(row.get("dividend_postings") for row in events)
        publish=(*history,"publish","--source-run-id",run_id,"--event-upper-seq",str(count-1),
                 "--experiment-id",response["book"]["config"]["strategy_id"],"--policy-scope","etf")
        if case=="three-periods":
            evidence=next((root/LANES/"assets/wave16/test_only_sources").glob(case+"_evidence.json"))
            sealed=evidence.read_bytes()
            try:
                evidence.write_bytes(sealed+b" ")
                run("04_changed_market_evidence_refused",publish,code=2,why="ETF_APPROVED_SOURCE_CHANGED")
            finally:
                evidence.write_bytes(sealed)
        result=run(case+"_04_publish",publish)
        assert run(case+"_04_publish_again",publish)==result
        report=result["history"]["performance"]
        assert (report["closing_nav"],report["fees"])==(nav,fee)
        assert report["source_ledger_id"]==events[-1]["ledger_id"]
        assert result["reconciled_fills"]==2
        assert report["execution_assumptions"]["actual_broker_orders"] is False
        write(out/(case+"_03.json"),response)
        write(out/(case+"_04.json"),result)
        summaries[case]={"run_id":run_id,"report_id":report["report_id"],"nav":nav,"fees":fee,"events":count}
    ref = summaries["three-periods"]
    args=(*history,"read","--source-run-id",ref["run_id"],"--decision-at",datetime.now(timezone.utc).isoformat())
    old=run("ETF_read_before_policy_withdrawal",args)
    withdraw = """from pathlib import Path
import sys, json
from domains.user_config.store import SimulationPolicies
store=SimulationPolicies(Path(sys.argv[1]))
version=store.state("etf")["revision"]
print(json.dumps(store.mutate("withdraw","etf",version,"isolated_test",active_id=version,confirmed=True)))
"""
    run("ETF_test_policy_withdrawn",("-c",withdraw,policies))
    start("three-periods","withdrawn_policy_refuses_new_03",why="POLICY_NOT_AVAILABLE")
    assert run("ETF_historical_04_survives_policy_withdrawal",args)==old
    original_publish = (*history,"publish","--source-run-id",ref["run_id"],"--event-upper-seq",str(ref["events"]-1),
                        "--experiment-id","ETF-ISOLATED-TEST:three-periods","--policy-scope","etf")
    assert run("ETF_historical_04_rebuild_after_withdrawal",original_publish)==read(out/"three-periods_04.json")
    with closing(sqlite3.connect(policies.as_uri()+"?mode=ro",uri=True)) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone()==("ok",)
        assert conn.execute("SELECT count(*) FROM replay_admissions").fetchone()==(2,)
        assert conn.execute("SELECT count(*) FROM portfolio_events").fetchone()==(12,)
    assert {p:sha(p) for p in db_hashes}==db_hashes
    assert all(sha(PROJECT/rel)==digest for rel,digest in source.items())
    write(out/"verification.json",{"status":"PASS_NORMAL_ETF_REPLAY_WITH_ISOLATED_AUTHORITY_ONLY",
        "commands":commands,"cases":summaries,"stock_03_unchanged":True,"stock_04_unchanged":True,
        "original_read_only_sha256":source,"formal_ETF_registry_rows":0,"actual_business_admissions":0})
    print(f"PASS {len(commands)} subprocesses, two native admitted runs and two native reports in isolated state.")


if __name__=="__main__":
    args=ArgumentParser(description=__doc__)
    args.add_argument("--out",type=Path,required=True)
    out=args.parse_args().out.resolve()
    assert out.parent==HERE
    verify(out)
