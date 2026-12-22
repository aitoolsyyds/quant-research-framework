"""Re-run the original option CLI, immutable sample and original 04 in an isolated tree."""
from contextlib import closing
import csv
from datetime import datetime, timezone
from decimal import Decimal
from difflib import unified_diff
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import selectors
import shlex
import shutil
import sqlite3
import subprocess
import sys
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANE = Path("05_数据与运行支撑/项目地图/V1.2并行分派")
REPLAY = LANE / "research/wave4"
PHYSICAL = LANE / "execution/wave7"
ORIGINAL = REPLAY / "moderator_recheck"
BIND = LANE / "assets/wave14/CBOE_SPY_TWO_SNAPSHOT_INPUT.json"
ZIP = LANE / "research/wave2/sources/cboe_eod_sample.download"
LAYOUT = ZIP.with_name("cboe_eod_layout.pdf")
NATIVE = Path("03_风控与交易执行/V1.2自有模拟/paper_ledger.py")
DAY, EXPIRY = "2023-08-25", "2023-09-15"
FILES = ("option_replay.py", "spy_close_evidence.py")
CRASH = """
import signal,sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
import option_replay as replay
original=replay.post
def stop_after_insert(*args,**kwargs):
    row=original(*args,**kwargs)
    if row["event"]["kind"]=="close":
        print("SPY_CLOSE_INSERTED_BEFORE_COMMIT",flush=True)
        signal.pause()
    return row
replay.post=stop_after_insert
replay.advance(Path(sys.argv[2]),"spy","close",sys.argv[3])
"""


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def dump(path, body):
    path.write_text(json.dumps(body, ensure_ascii=False, indent=2) + "\n")


def body_hash(body):
    return sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def patch():
    parts = []
    for name in FILES:
        baseline = HERE / "baseline" / name
        original = baseline.read_text().splitlines(keepends=True) if baseline.exists() else []
        candidate = (HERE / "candidate" / name).read_text().splitlines(keepends=True)
        path = REPLAY / name
        parts.extend(unified_diff(original, candidate, f"a/{path}" if baseline.exists() else "/dev/null", f"b/{path}"))
    (HERE / "03_spy_same_day_close.patch").write_text("".join(parts))


def native_rows(path):
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as db:
        assert db.execute("PRAGMA quick_check").fetchone() == ("ok",)
        return db.execute("SELECT kind FROM research_event WHERE account='spy' ORDER BY seq").fetchall()


def verify_run(out):
    out.mkdir()
    mirror = out / "mirror"
    source = read(PROJECT / BIND)
    files = [REPLAY / "option_replay.py", REPLAY / "build_inputs.py", BIND, ZIP, LAYOUT, NATIVE, LANE / "portal/performance.py",
             Path(source["prior_native_evidence"]["path"]).relative_to(PROJECT),
             *(ORIGINAL / f for f in ("evidence.json", "verification.json", "option_research.sqlite3",
                                     "spy_expiry.json", "spy_mark.json", "spy_pending_after_reopen.json", "spx_after_value_date.json")),
             *(PHYSICAL / f for f in ("physical_expiry.py","public_terms.json","synthetic_evidence.json","verify_physical.py")),
             Path(read(PROJECT / PHYSICAL / "public_terms.json")["business_day_source"]["path"])]
    seals = {str(path):sha(PROJECT/path) for path in files}
    for path in files:
        dest = mirror / path
        dest.parent.mkdir(parents=True,exist_ok=True)
        shutil.copyfile(PROJECT/path,dest)
    checks, commands = [], []

    def check(name, condition):
        assert condition,name
        checks.append(name)

    def log(name, args, result, *, status=0, is_json=True):
        path = out / (name+".log")
        path.write_text(result.stdout+result.stderr)
        commands.append({"name":name,"cwd":str(mirror),"command":shlex.join(args),"exit_code":result.returncode,"log":str(path)})
        check(name+" exit code", result.returncode == status)
        return json.loads(result.stdout) if is_json else result.stdout

    def call(name, args, *, status=0, is_json=True):
        argv=list(map(str,args))
        result = subprocess.run(argv,cwd=mirror,text=True,capture_output=True,timeout=35)
        return log(name,argv,result,status=status,is_json=is_json)

    check("original 03 matches candidate baseline", seals[str(REPLAY/"option_replay.py")] == sha(HERE/"baseline/option_replay.py"))
    args = ["patch","-p1","-f","-i",HERE/"03_spy_same_day_close.patch"]
    call("patch_dry_run",[*args,"--dry-run"],is_json=False)
    call("patch_apply_in_mirror",args,is_json=False)
    check("only reviewed 03 module pair apply and original 04 source bytes are exact",
          all(sha(mirror/REPLAY/name)==sha(HERE/"candidate"/name) for name in FILES)
          and sha(mirror/LANE/"portal/performance.py")==seals[str(LANE/"portal/performance.py")])

    raw_archive = mirror / ZIP
    observed=[]
    with ZipFile(raw_archive) as archive:
        for ref in source["same_archive_two_csv_views"]:
            raw=archive.read(ref["member"])
            expected=ref["selected_fields"]
            identity=("underlying_symbol","quote_date","root","expiration","strike","option_type")
            matches=[(i,{key:row[key] for key in expected}) for i,row in
                      enumerate(csv.DictReader(StringIO(raw.decode("utf-8-sig"))),2)
                      if all(row[key]==expected[key] for key in identity)]
            check("unique original selected row and member hash for "+ref["member"],
                  matches==[(ref["csv_line"],expected)] and sha256(raw).hexdigest()==ref["member_sha256"])
            observed.append(matches[0][1])
    check("same ZIP supports both quoted sides and marks without using daily trade close",
          observed[0]==observed[1] and [observed[0][field] for field in ("ask_1545","bid_eod","ask_eod","bid_size_eod")]==
          ["6.4700","6.0200","6.0600","61"] and sha(raw_archive)==source["archive"]["sha256"])

    app=mirror/REPLAY/"option_replay.py"
    base=mirror/ORIGINAL/"evidence.json"
    output=mirror/REPLAY/"wave23_output"
    output.mkdir()
    db=output/"spy_round_trip.sqlite3"
    old_db=output/"old_modes.sqlite3"

    def cli(database, account, *rest):
        return list(map(str,[sys.executable,"-B",app,database,account,*rest]))

    def native(name,*rest,account="spy",database=db,status=0,reason=None):
        result=call(name,cli(database,account,*rest),status=status)
        if reason:
            check(name+" refusal reason", result=={"status":"REJECTED","reason":reason})
        return result

    def initialize(name, *, qty=1, approved=True, account="spy", database=db, status=0, reason=None):
        args=["init","--evidence",base,"--evidence-sha256",sha(base),"--cash-cents","1000000","--contracts",str(qty)]
        if approved:
            args.append("--same-day-close")
        return native(name,*args,account=account,database=database,status=status,reason=reason)

    initialize("other_osi_contract_refused",account="spx",status=2,reason="SPY_CLOSE_CONTRACT_NOT_APPROVED")
    initialize("request_two_contracts_refused",qty=2,status=2,reason="SPY_CLOSE_ONE_CONTRACT_REQUIRED")
    initialize("quantity_above_original_ask_display_refused",qty=169,status=2,reason="INVALID_RESEARCH_ACCOUNT_CONFIG")
    check("refused enrollment does not create a native book",not db.exists())

    review=mirror/BIND
    trusted=review.read_bytes()
    wrong=read(review)
    wrong["model_valuation_cutoff_utc"]="2023-08-25T20:00:00+00:00"
    try:
        dump(review,wrong)
        initialize("alternate_regular_equity_cutoff_cannot_become_source",status=2,
                   reason="SPY_CLOSE_SOURCE_SHA_MISMATCH:"+review.name)
        check("modified source rejected before SQLite creation",not db.exists())
    finally:
        review.write_bytes(trusted)
    archived=raw_archive.read_bytes()
    try:
        raw_archive.write_bytes(archived+b" ")
        initialize("changed_archive_rejected_even_with_unchanged_approved_handoff",status=2,
                   reason="SPY_CLOSE_SOURCE_SHA_MISMATCH:"+raw_archive.name)
        check("modified archive also rejected before SQLite creation",not db.exists())
    finally:
        raw_archive.write_bytes(archived)

    created=initialize("initialize_only_sealed_single_contract")
    native("cannot_close_before_open_or_mark","append","close",DAY,status=2,reason="LIFECYCLE_ORDER_INVALID")
    opened=native("first_snapshot_ask_open","append","open",DAY)
    marked=native("first_snapshot_mid_mark","append","mark",DAY)
    pristine=sha(db)
    native("same_day_close_cannot_use_later_business_day","append","close","2023-08-28",status=2,reason="SPY_CLOSE_QUOTE_DATE_MISMATCH")
    native("expiration_day_is_not_pre_expiry","append","close",EXPIRY,status=2,reason="SPY_CLOSE_MUST_BE_PRE_EXPIRY")
    native("no_03_exact_exit_tick_cli","append","close","2023-08-25T20:15:00Z",status=2,
           reason="Invalid isoformat string: '2023-08-25T20:15:00Z'")
    check("clock rejections made no write",sha(db)==pristine)

    crash_argv=list(map(str,[sys.executable,"-B","-c",CRASH,mirror/REPLAY,db,DAY]))
    with subprocess.Popen(crash_argv,cwd=mirror,text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE) as child:
        try:
            with selectors.DefaultSelector() as sel:
                sel.register(child.stdout,selectors.EVENT_READ)
                check("real close transaction reaches staged insert before interruption",bool(sel.select(12)))
                ready=child.stdout.readline()
            check("close event inserted in transaction and child awaits commit",ready.strip()=="SPY_CLOSE_INSERTED_BEFORE_COMMIT")
        finally:
            child.kill()
            stdout,stderr=child.communicate(timeout=6)
        log("interruption_after_insert_before_commit",crash_argv,
            subprocess.CompletedProcess(crash_argv,child.returncode,ready+stdout,stderr),status=-9,is_json=False)
    check("external reopen after process death sees an untouched marked book",
          native_rows(db)==[("initial_cash",),("open",),("mark",)] and sha(db)==pristine)
    open_book=native("only_one_open_contract_after_restart","snapshot")
    check("surviving state before close includes exactly one contract and the original 04 mark",
          open_book["contracts_open"]==1 and open_book["cash_usd"]=="9353.00" and open_book["nav_usd"]=="9999.00")
    code=cli(db,"spy","append","close",DAY)
    children=[subprocess.Popen(code,cwd=mirror,text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE) for _ in range(2)]
    replies=[]
    try:
        for i, child in enumerate(children,1):
            stdout,stderr=child.communicate(timeout=18)
            replies.append(log(f"parallel_same_close_{i}",code,subprocess.CompletedProcess(code,child.returncode,stdout,stderr)))
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)
    close=replies[0]["event"]
    check("concurrent authorized close persists exactly one event and same receipt",
          sorted(reply["status"] for reply in replies)==["INSERTED","REPLAYED"]
          and replies[1]["event"]==close and native_rows(db)==[("initial_cash",),("open",),("mark",),("close",)])
    credit=Decimal(observed[0]["bid_eod"])*100
    cost=Decimal(observed[0]["ask_1545"])*100
    check("independent cents equal native cash, exit size and realized model loss",
          created["event"]["available_cash_cents"]==1000000 and opened["event"]["cash_delta_cents"]==int(-cost*100)
          and close["cash_delta_cents"]==int(credit*100) and close["nav_cents"]==995500 and marked["event"]["nav_cents"]==999900
          and close["contracts_open"]==close["contracts_expired_outcome_unresolved"]==close["settlement_receivable_cents"]==0
          and close["detail"]["realized_model_pnl_cents"]==int((credit-cost)*100)
          and close["detail"]["displayed_size_reference"]==61 and close["detail"]["assumed_fees_cents"]==0)
    check("local write and model cutoff are recorded apart from unknown actual clocks",
          close["detail"]["modeled_exit_cut_at_utc"]=="2023-08-25T20:15:00Z"
          and datetime.fromisoformat(close["detail"]["local_recorded_at_utc"])<=datetime.now(timezone.utc)
          and all(close["detail"][field] is None for field in (
            "market_observation_utc","historical_project_received_at_utc","actual_cash_settled_at_utc"))
          and all(value is None for value in close["native_evidence"].values()))
    settled=sha(db)
    final=native("reopen_completed_spy_book","snapshot")
    check("native replays do not modify bytes or reopen position",
          native("same_trade_replayed_after_reopen","append","close",DAY)=={"status":"REPLAYED","event":close}
          and final["contracts_open"]==0 and final["cash_usd"]==final["nav_usd"]=="9955.00" and sha(db)==settled)
    native("closed_position_cannot_expire_into_physical_delivery","append","expiry",EXPIRY,status=2,reason="LIFECYCLE_ORDER_INVALID")
    native("changed_repeat_date_conflict","append","close","2023-08-28",status=2,reason="EVENT_KEY_PAYLOAD_CONFLICT")
    report=call("original_04_reads_bound_native_sqlite",[sys.executable,"-B",HERE/"report_spy_pair.py","--source-tree",mirror,"--db",db])
    value=report["report"]
    check("original 04 sees all three model checkpoints and preserves exact source binding",
          value["opening_nav"]=="10000.00" and value["closing_nav"]=="9955.00" and value["net_return_pct"]=="-0.45000000"
          and value["fees"]=="0.00" and value["event_upper_seq"]==3 and value["source_ledger_id"]==close["ledger_id"]
          and value["source_ledger_sha256"]==body_hash(final)
          and [r["nav"] for r in value["valuations"]]==["10000.00","9999.00","9955.00"]
          and value["first_input_complete_at"]==close["detail"]["local_recorded_at_utc"] and sha(db)==settled)

    wrong_db=output/"isolated_wrong_cash.sqlite3"
    shutil.copyfile(db,wrong_db)
    with closing(sqlite3.connect(wrong_db)) as conn, conn:
        forged={**close,"available_cash_cents":995600,"nav_cents":995600}
        forged.pop("ledger_id")
        forged["ledger_id"]=body_hash(forged)
        conn.execute("UPDATE research_event SET body=?,ledger_id=? WHERE account='spy' AND kind='close'",
                     (json.dumps(forged,sort_keys=True,separators=(",",":")),forged["ledger_id"]))
    wrong_sha=sha(wrong_db)
    native("rehashed_bad_accounting_refused","snapshot",database=wrong_db,status=2,reason="SPY_CLOSE_ACCOUNTING_MISMATCH")
    check("refused tampered book read remains read only",sha(wrong_db)==wrong_sha)
    future_db=output/"isolated_future_local_clock.sqlite3"
    shutil.copyfile(db,future_db)
    with closing(sqlite3.connect(future_db)) as conn, conn:
        forged={**close,"detail":{**close["detail"],"local_recorded_at_utc":"2099-08-25T20:15:00Z"}}
        forged.pop("ledger_id")
        forged["ledger_id"]=body_hash(forged)
        conn.execute("UPDATE research_event SET body=?,ledger_id=? WHERE account='spy' AND kind='close'",
                     (json.dumps(forged,sort_keys=True,separators=(",",":")),forged["ledger_id"]))
    native("rehashed_future_local_recording_refused","snapshot",database=future_db,status=2,
           reason="SPY_CLOSE_LOCAL_RECORDING_CLOCK_INVALID")

    for acct in ("spy","spx"):
        initialize("original_initialize_"+acct,account=acct,approved=False,database=old_db)
        for stage in ("open","mark"):
            native("original_"+acct+"_"+stage,"append",stage,DAY,account=acct,database=old_db)
    old_open=native("historical_spy_still_open","snapshot",database=old_db)
    check("legacy SPY hold branch is exact original 03 snapshot",
          old_open["contracts_open"]==1 and old_open["nav_usd"]=="9999.00"
          and old_open["events"][-1]==read(mirror/ORIGINAL/"spy_mark.json")["event"])
    native("old_mode_cannot_receive_new_close","append","close",DAY,database=old_db,status=2,reason="SPY_CLOSE_RESEARCH_PROFILE_REQUIRED")
    native("original_spy_physical_expiry","append","expiry",EXPIRY,database=old_db)
    native("original_spx_cash_expiry","append","expiry",EXPIRY,account="spx",database=old_db)
    native("original_spx_value_day_cash","append","cash_delivery","2023-09-18",account="spx",database=old_db)
    spy_expired=native("original_spy_unresolved_snapshot","snapshot",database=old_db)
    spx_expired=native("original_spx_cash_snapshot","snapshot",account="spx",database=old_db)
    check("legacy SPY and SPX terminal behavior equal exact archived snapshots",
          spy_expired==read(mirror/ORIGINAL/"spy_pending_after_reopen.json")
          and spx_expired==read(mirror/ORIGINAL/"spx_after_value_date.json")
          and spy_expired["unresolved_expiries"]==1 and spy_expired["cash_usd"]=="9353.00" and spy_expired["nav_usd"] is None)
    physical=call("original_physical_expiry_and_recovery_regression",
                  [sys.executable,"-B",mirror/PHYSICAL/"verify_physical.py",mirror/PHYSICAL/"wave23_regression"])
    check("existing physical expiry separate regression succeeds",physical["status"]=="PASS")
    check("all original bound inputs remain byte identical",all(sha(PROJECT/path)==checksum for path,checksum in seals.items()))
    dump(out/"03_closed_book.json",final)
    dump(out/"04_input.json",report["input"])
    dump(out/"04_report.json",value)
    dump(out/"verification.json",{
        "status":"PASS","checks":checks,"commands":commands,"input_seals":seals,"source_pair_sha256":seals[str(BIND)],
        "db":str(db),"db_sha256":settled,"book":final,"report":value,"physical_regression":physical,
        "independent_accounting":{"opening_debit":str(cost),"closing_credit":str(credit),"pnl":str(credit-cost)},
    })
    print(f"PASS {len(checks)} checks; {len(commands)} direct processes; 04 closing NAV {value['closing_nav']}")


if __name__=="__main__":
    if sys.argv[1]=="--build-patch":
        patch()
    else:
        output=(HERE/sys.argv[1]).resolve()
        assert output.parent==HERE
        verify_run(output)
