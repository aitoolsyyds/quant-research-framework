"""Exercise original 02, 03 and 04 normal CLI entries in a disposable project mirror."""
from argparse import ArgumentParser
from contextlib import closing
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import file_digest, sha256
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parent.parent.relative_to(PROJECT)
ASSETS = LANES / "assets/wave15"
SELECT = LANES / "selection"
PORTAL = Path("05_数据与运行支撑/Investment_OS_2.0")
NATIVE = Path("03_风控与交易执行/V1.2自有模拟")
CONTROL = LANES.parent / "V1.2中控联调"
STOCK = CONTROL / "portal_canonical_acceptance/admitted_history_readback_v2"
STOCK_ROOT = Path("因子研究与量化选股")
C = STOCK_ROOT / "研究推进_2026-12-01/C_程序规则/score_handoff_v1/export"
D = STOCK_ROOT / "中控/新中控接手_2026-12-01/首批正式执行合同_v1.json"


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def stage(root):
    inputs = {}
    def copy(rel):
        real, local = PROJECT / rel, root / rel
        local.parent.mkdir(parents=True, exist_ok=True)
        inputs[str(rel)] = sha(real)
        shutil.copyfile(real, local)
        assert sha(local) == inputs[str(rel)]

    for group in (PORTAL / "domains", NATIVE):
        for path in (PROJECT / group).rglob("*"):
            if path.is_file() and "__pycache__" not in path.parts:
                copy(path.relative_to(PROJECT))
    for rel in (SELECT / "selection.py", SELECT / "etf_intake.py", SELECT / "etf_control.json",
                SELECT / "policy.json", LANES / "portal/history.py", LANES / "portal/performance.py",
                CONTROL / "historical_03_to_04.py", D):
        copy(rel)
    for value in read(PROJECT / SELECT / "etf_control.json")["refs"].values():
        copy(Path(value["path"]))
    folder = root / C
    folder.parent.mkdir(parents=True, exist_ok=True)
    folder.symlink_to(PROJECT / C, target_is_directory=True)
    shutil.copytree(HERE / "fixtures", root / ASSETS / "fixtures")
    for path in (HERE / "base").rglob("*.py"):
        rel = path.relative_to(HERE / "base")
        assert sha(root / rel) in {sha(path), sha(HERE / "candidate" / rel)}, rel
        shutil.copyfile(path, root / rel)
    for path in (HERE / "candidate").rglob("*.py"):
        rel = path.relative_to(HERE / "candidate")
        if not (HERE / "base" / rel).exists() and (root / rel).is_file():
            assert sha(root / rel) == sha(path)
            (root / rel).unlink()
    return inputs


def verify(out):
    out.mkdir()
    root = out / "mirror"
    owning = stage(root)
    portal = root / PORTAL
    selection = root / SELECT / "selection.py"
    active = root / ASSETS / "test_state"
    active.mkdir(parents=True)
    shared = out / "stock_state"
    shared.mkdir()
    for name in ("policies.sqlite3","admitted_history.sqlite3"):
        raw = STOCK / "state" / name
        owning[str(raw)] = sha(PROJECT / raw)
        shutil.copyfile(PROJECT / raw, shared / name)
    old_hashes = {p: sha(p) for p in shared.glob("*.sqlite3")}
    commands = []
    def run(label, args, exit_code=0, reason=None, json_output=True):
        argv = [sys.executable, "-B", *map(str,args)]
        p = subprocess.run(argv, cwd=portal, capture_output=True, text=True, timeout=60)
        assert p.returncode == exit_code, (label, argv, p.returncode, p.stdout, p.stderr)
        reply = json.loads(p.stdout) if json_output else None
        if reason:
            assert reply.get("reason") == reason, (label, reply)
        commands.append({"name":label,"argv":argv,"exit":p.returncode,
                         "result": (reply or {}).get("reason",(reply or {}).get("status","OK"))})
        return reply

    stock_run = read(PROJECT / STOCK / "Mom12m_report.json")["history"]["run"]["source_run_id"]
    old03 = ("-m","domains.user_config.replay","--policy-db",shared/"policies.sqlite3","read","--run-id",stock_run)
    old04 = ("-m","domains.historical_performance.admitted","--state-dir",shared,"read","--source-run-id",stock_run,
             "--decision-at",datetime.now(timezone.utc).isoformat())
    stock_before = [run("old_stock_03",old03), run("old_stock_04",old04)]
    stock_outputs = root / SELECT / "stock_before"
    run("old_stock_02", (selection,"--output",stock_outputs),json_output=False)
    stock02 = {f.name:sha(f) for f in stock_outputs.glob("*.json")}
    patch = HERE / "etf-simulation-control.patch"
    for action in (("git","apply","--check",str(patch)),("git","apply",str(patch))):
        subprocess.run(action,cwd=root,check=True)
    for path in (HERE / "candidate").rglob("*.py"):
        rel = path.relative_to(HERE / "candidate")
        assert sha(root / rel) == sha(path)
    assert [run("stock_preserved_03",old03), run("stock_preserved_04",old04)] == stock_before
    stock_outputs_after = root / SELECT / "stock_after"
    run("stock_preserved_02",(selection,"--output",stock_outputs_after),json_output=False)
    assert {f.name:sha(f) for f in stock_outputs_after.glob("*.json")} == stock02 and len(stock02)==7
    for label, case, at, code, why in (
        ("real_SPY_observation","spy-etf-mom12m-202610-observation-control-v1","2026-12-08T04:30:30Z",0,None),
        ("real_SPY_same_cut","spy-etf-mom12m-202307-historical","2023-08-22T13:29:29.500000000Z",2,
         "ETF_HISTORICAL_ADMISSION_UNPROVEN")):
        result = run(label,(selection,"--etf-research-case",case,"--as-of",at),code,why)
        assert result["analysis_target"] is None and result["order_target"] is None and not result["order_authorization"]
        write(out/(label+".json"),result)
    source = PROJECT / LANES / "assets/wave12/verified_01/same_cut_evidence.json"
    args = ("-m","domains.user_config.replay","--policy-db",shared/"policies.sqlite3","start","--policy-scope","value",
            "--packet",source,"--packet-sha256",sha(source))
    run("real_SPY_03_formal_rejection",args,2,"HISTORICAL_PACKET_NOT_APPROVED")
    run("real_SPY_04_formal_rejection",("-m","domains.historical_performance.admitted","--state-dir",shared,
        "publish","--source-run-id",sha(source),"--event-upper-seq","0","--experiment-id","spy-20230822",
        "--policy-scope","value"),2,"ADMITTED_RUN_UNKNOWN")

    entry03 = ("-m","domains.user_config.replay","etf-simulation-control","--state-dir",active)
    entry04 = ("-m","domains.historical_performance.admitted","--state-dir",active,"etf-simulation-control")
    def target(case):
        result = run("02_"+case,(selection,"--etf-simulation-control",case))
        path = out/(case+"_02.json")
        write(path,result)
        return path

    pos = target("positive")
    assert read(pos)["selected_security"] == "SHARADAR:999999981"
    for case, reason in (
        ("no-approval","ETF_ISOLATED_POLICY_GRANT_MISSING"),("mixed-stock","ETF_ONLY_MEMBERS_REQUIRED"),
        ("late-membership","ETF_QUALIFICATION_NOT_RECEIVED_AT_DECISION"),
        ("late-policy-receipt","ETF_POLICY_NOT_RECEIVED_AT_DECISION"),
        ("late-rating","ETF_RATING_NOT_RECEIVED_AT_DECISION"),("no-quote-receipt","ETF_QUOTE_RECEIPT_MISSING"),
        ("late-quote","ETF_QUOTE_NOT_RECEIVED_AT_DECISION"),("wrong-clock","ETF_DECISION_OR_EXECUTION_WINDOW_INVALID"),
        ("wrong-route","ETF_QUOTE_IDENTITY_OR_ROUTE"),("late-policy","ETF_ISOLATED_POLICY_NOT_EFFECTIVE"),
        ("historical-spy","ETF_ISOLATED_CASE_NOT_APPROVED")):
        run("02_deny_"+case,(selection,"--etf-simulation-control",case),2,reason)
        run("03_deny_"+case,(*entry03,"--case",case,"--target",pos),2,reason)
    for case, reason in (("withdrawn","ETF_QUOTE_WITHDRAWN"),
                         ("withdrawn-before-decision-late-receipt","ETF_QUOTE_WITHDRAWN"),
                         ("expired-quote","ETF_QUOTE_NOT_VALID_AT_EXECUTION"),
                         ("insufficient-size","ETF_QUOTE_SIZE_EXCEEDED"),("risk-denied","ORDER_QUANTITY_LIMIT_EXCEEDED")):
        run("03_deny_"+case,(*entry03,"--case",case,"--target",target(case)),2,reason)
    tampered = deepcopy(read(pos))
    wrong_target = tampered["targets"][0]["target"]
    wrong_target["decision_at"] = "2022-06-16T13:30:00Z"
    tampered["targets"][0]["target_id"] = sha256(
        json.dumps(wrong_target, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    tampered_path = out/"tampered_target.json"
    write(tampered_path,tampered)
    run("03_mutated_target",(*entry03,"--case","positive","--target",tampered_path),2,"ETF_02_TARGET_BINDING_MISMATCH")
    run("03_shared_policy_refused",("-m","domains.user_config.replay","--policy-db",shared/"policies.sqlite3",
        *entry03[2:],"--case","positive","--target",pos),2,"ETF_SHARED_POLICY_DATABASE_FORBIDDEN")
    fixture = root / ASSETS / "fixtures/positive.json"
    original = fixture.read_bytes()
    try:
        fixture.write_bytes(original + b" ")
        run("02_unsealed_input_refused",(selection,"--etf-simulation-control","positive"),2,"CONTENT_BINDING_MISMATCH")
    finally:
        fixture.write_bytes(original)
    assert not list(active.iterdir())
    accepted = run("03_positive",(*entry03,"--case","positive","--target",pos))
    assert run("03_reopen_duplicate",(*entry03,"--case","positive","--target",pos)) == accepted
    book = accepted["book"]
    posted = [(event["kind"], p) for event in book["events"] for p in event.get("dividend_postings",[])]
    assert [p["stage"] for _, p in posted] == ["accrue","pay"]
    assert Decimal(posted[0][1]["receivable_change"]) == Decimal("11.25")
    assert Decimal(posted[0][1]["cash_credit"]) == 0 and Decimal(posted[1][1]["cash_credit"]) == Decimal("11.25")
    assert book["events"][-1]["nav_exact"] == "1015.73" and book["events"][-1]["fees_to_date"] == "4.52"
    assert book["events"][-1]["positions"] == {}
    output = ("--case","positive","--target",pos,"--run-id",book["run_id"])
    report = run("04_positive",(*entry04,*output))
    assert run("04_reopened",(*entry04,*output)) == report
    assert report["report"]["closing_nav"] == "1015.73" and report["report"]["fees"] == "4.52"
    assert report["reconciled_fills"] == 2 and not report["actual_order_authority"]
    run("04_other_run_refused",(*entry04,*output[:-1],"0"*64),2,"ETF_RUN_ID_MISMATCH")
    run("04_formal_store_hides_synthetic",("-m","domains.historical_performance.admitted","--state-dir",shared,
        "read","--source-run-id",book["run_id"]),2,"ADMITTED_HISTORY_UNKNOWN")
    assert {p:sha(p) for p in old_hashes} == old_hashes
    assert all(sha(PROJECT/path)==digest for path,digest in owning.items())
    db = active/"etf_control.sqlite3"
    assert [p.name for p in active.iterdir()] == [db.name]
    with closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone()==("ok",)
        assert conn.execute("SELECT count(*) FROM portfolio_runs").fetchone()==(1,)
        assert conn.execute("SELECT count(*) FROM portfolio_events").fetchone()==(8,)
    write(out/"positive_03.json",accepted)
    write(out/"positive_04.json",report)
    write(out/"verification.json",{"status":"PASS_SYNTHETIC_ETF_02_03_04_ONLY","commands":commands,
          "stock_02_sha256_identical":stock02,"stock_nav":stock_before[1]["report"]["closing_nav"],
          "isolated_run_id":book["run_id"],"report_id":report["report"]["report_id"],
          "closing_nav":report["report"]["closing_nav"],"fees":report["report"]["fees"],
          "source_sha256_before_after":owning,"formal_admissions":0,"formal_reports":0})
    print(f"PASS {len(commands)} native subprocesses")


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--out",type=Path,required=True)
    out = parser.parse_args().out.resolve()
    assert out.parent == HERE
    verify(out)
