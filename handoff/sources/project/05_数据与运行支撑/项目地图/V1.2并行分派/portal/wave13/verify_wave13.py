"""Re-run P1 order/withdrawal, feedback and continuous grid boundaries in isolated state."""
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
PROJECT = HERE.parents[4]
MAP = HERE.parents[2]
PACK = MAP / "V1.2_P1共用测试包_1.0.0"
P2 = MAP / "V1.2_P2固定样例联验"
CONTROL = MAP / "V1.2中控联调"
EXEC = HERE.parents[1] / "execution"
RESEARCH = PROJECT / "01_投资目标与研究/V1.2判断卡制作/research_handoff.py"
SELECT = PROJECT / "02_因子研究与量化选股/V1.2选股制作"
NATIVE = PROJECT / "03_风控与交易执行/V1.2自有模拟/paper_ledger.py"
CONTINUOUS = EXEC / "continuous_paper.py"
MARKET = EXEC / "market_fixture.json"
OPEN = "2026-12-08T14:30:00Z"
DECISION = "2026-12-07T21:06:00Z"
CLIP = "2026-12-07T21:14:00Z"
TERMINAL = "2026-12-08T14:31:00Z"

sys.path.insert(0, str(HERE.parent))
from performance import build_report, document, instant, timestamp
from history import PortalHistory
from ledger_inputs import normalized, point


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")
    return path


def just_before(value):
    return timestamp((instant(value) - timedelta(microseconds=1)).isoformat())


class Runner:
    def __init__(self, out):
        self.out = out
        self.logs = []

    def verify_result(self, label, cmd, process, code=0, reason=None, *, keep=None):
        self.logs.append({"name":label,"command":cmd,"exit_code":process.returncode,"stderr":process.stderr})
        assert process.returncode == code, (label,process.stdout,process.stderr)
        body = json.loads(process.stdout) if process.stdout else None
        if reason:
            assert (body or {}).get("reason") == reason or process.stderr.strip().splitlines()[-1].endswith(reason), label
        if keep and body is not None:
            save(self.out/keep, body)
        return body

    def run(self, label, program, *args, code=0, reason=None, keep=None):
        cmd = [sys.executable,"-B",str(program),*map(str,args)]
        process = subprocess.run(cmd,cwd=PROJECT,capture_output=True,text=True,timeout=15)
        return self.verify_result(label,cmd,process,code,reason,keep=keep)

    def native(self, label, db, *args, **kw):
        return self.run(label,NATIVE,"--db",db,*args,**kw)

    def con(self, label, db, *args, **kw):
        return self.run(label,CONTINUOUS,"--db",db,*args,**kw)


def event_types(db):
    with closing(sqlite3.connect(db.as_uri()+"?mode=ro", uri=True)) as connection:
        assert connection.execute("PRAGMA integrity_check").fetchall()==[("ok",)]
        assert not connection.execute("PRAGMA foreign_key_check").fetchall()
        return [kind for kind, in connection.execute("SELECT kind FROM event ORDER BY seq")]


def db_probe(db):
    with closing(sqlite3.connect(db, timeout=0)) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as error:
            assert error.sqlite_errorcode == sqlite3.SQLITE_BUSY
            return error.sqlite_errorname
    raise AssertionError("A second SQLite writer bypassed the staged native write")


def get_line(process):
    ready, _, _ = select.select([process.stdout], [], [], 6)
    assert ready, "Native transaction did not reach its tracepoint"
    return process.stdout.readline().strip()


def native_trace(mode, args):
    """Pause only inside SQLite trace hooks while running the unmodified CLI."""
    sys.path.insert(0,str(NATIVE.parent))
    import paper_ledger
    connect = sqlite3.connect
    def traced(*arguments, **options):
        db = connect(*arguments, **options)
        def on_statement(sql):
            if mode == "hold" and sql.upper() == "COMMIT":
                print("SQLITE_STAGED",flush=True)
                sys.stdin.readline()
            if mode == "contend" and sql.upper() == "BEGIN IMMEDIATE":
                print("SQLITE_BEGIN_ATTEMPT",flush=True)
        db.set_trace_callback(on_statement)
        return db
    sqlite3.connect = traced
    sys.argv = [str(NATIVE),*args]
    paper_ledger.main()


def args_to_advance(db, target, action, at, event=None, *extra):
    return ["--db",str(db),"advance","--target-id",target,"--kind",action,"--event-id",event or action,"--at",at,*extra]


def race(run, db, target, first, second):
    launch = [sys.executable,"-B",str(Path(__file__).resolve()),"--native-trace"]
    held = launch+["hold"]+args_to_advance(db,target,first,OPEN)
    competing = launch+["contend"]+args_to_advance(db,target,second,OPEN)
    prior = event_types(db)
    processes = []
    try:
        p = subprocess.Popen(held,cwd=PROJECT,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        processes.append(p)
        assert get_line(p)=="SQLITE_STAGED"
        assert event_types(db)==prior==["submit"]
        lock = db_probe(db)
        independent = run.native("reopened_while_first_uncommitted_"+first,db,"lookup","--target-id",target)
        assert independent["status"] == "PENDING"
        q = subprocess.Popen(competing,cwd=PROJECT,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        processes.append(q)
        assert get_line(q)=="SQLITE_BEGIN_ATTEMPT"
        try:
            q.wait(timeout=0.15)
        except subprocess.TimeoutExpired:
            pass
        else:
            raise AssertionError("Competing native process finished before first COMMIT")
        p_out,p_err = p.communicate("commit\n",timeout=8)
        q_out,q_err = q.communicate(timeout=8)
        one=run.verify_result(f"race_{first}_first",held,subprocess.CompletedProcess(held,p.returncode,p_out,p_err))
        two=run.verify_result(f"race_{second}_second",competing,
                              subprocess.CompletedProcess(competing,q.returncode,q_out,q_err),
                              code=1 if first=="withdraw" else 0,
                              reason="INTENT_TERMINAL" if first=="withdraw" else None)
    finally:
        for proc in processes:
            if proc.poll() is None:
                proc.kill()
                proc.communicate(timeout=6)
    return {"same_fixture_clock":OPEN,"first":one,"second":two,"independent_writer_probe":lock,
            "second_process_attempted_begin_before_first_commit":True,"uncommitted_events_hidden":prior,
            "committed_event_order":event_types(db)}


def upstream(run, manifest):
    out=run.out
    p1_args=("--manifest-sha256",manifest)
    run.run("original_frozen_pack_verifier",PACK/"verify.py",keep="P1_original_verifier.json")
    def make(cutoff,label,prior=None):
        snapshot=run.run("05_"+label,RESEARCH,"publish",*p1_args,"--cutoff",cutoff,keep=f"05_{label}.json")
        previous=["--previous",prior] if prior else []
        envelope=run.run("01_"+label,RESEARCH,"judge","--snapshot",out/f"05_{label}.json",
                         "--snapshot-sha256",snapshot["content_sha256"],"--path","value",
                         *previous,keep=f"01_{label}.json")
        return envelope
    initial=make(DECISION,"original")
    revised=make(CLIP,"revision_at_actual_ingest",out/"01_original.json")
    prior=make(just_before(CLIP),"revision_one_microsecond_early",out/"01_original.json")
    assert revised["change"]["supersedes"]==initial["card"]["card_id"] and revised["change"]["effective_at"]==CLIP
    assert prior["card"]["decision"]=="candidate" and prior["change"] is None
    for label, at, code in (("score_early",just_before(DECISION),2),("score_exact",DECISION,0)):
        data=run.run(label,SELECT/"receive_p1_scores.py",*p1_args,"--batch","SCORES-A","--as-of",at,
                     code=code,reason="SIGNAL_NOT_AVAILABLE" if code else None,keep=label+".json")
        if not code:
            assert data["ranked"]==read(PACK/"expected.json")["scores"]["ranked"]
    empty=run.run("actual_empty_batch",SELECT/"receive_p1_scores.py",*p1_args,"--batch","SCORES-EMPTY",
                  "--as-of",DECISION,keep="02_empty_batch.json")
    assert empty["status"]=="ACCEPTED_EMPTY" and empty["min_score_rows"]==[]
    for label, source, batch in (("empty","original","SCORES-EMPTY"),
                                 ("withdrawn","revision_at_actual_ingest","SCORES-A")):
        no_target=run.run("02_no_target_"+label,SELECT/"build_p1_target.py",*p1_args,"--card",out/f"01_{source}.json",
                          "--batch",batch,keep=f"02_no_target_{label}.json")
        assert no_target["status"]=="NO_TARGET"
        empty_db=out/f"native_refuses_{label}.sqlite3"
        run.native("03_no_target_"+label,empty_db,"submit","--target",out/f"02_no_target_{label}.json",
                   code=1,reason="NO_TARGET")
        assert event_types(empty_db)==[]
    target=run.run("02_actual_positive_target",SELECT/"build_p1_target.py",*p1_args,"--card",out/"01_original.json",keep="02_target.json")
    assert target==read(P2/"one_command_run_002/02_target.json")
    return target,revised


def legacy_races(run, target, revised, manifest):
    result={}
    tid=target["target_id"]
    for first,second in (("withdraw","claim"),("claim","withdraw")):
        db=run.out/f"p1_{first}_wins.sqlite3"
        started=run.native("03_submit_for_"+first,db,"submit","--target",run.out/"02_target.json")
        assert started["status"]=="PENDING"
        branch=race(run,db,tid,first,second)
        result[first]=branch
        interim=run.native("03_after_race_"+first,db,"lookup","--target-id",tid,keep=f"race_{first}_lookup.json")
        run.run("04_refuses_unsettled_or_outside_legacy_close_"+first,P2/"replay.py","report-from-03",
                "--manifest-sha256",manifest,"--ledger",run.out/f"race_{first}_lookup.json",code=1,reason="LEDGER_NOT_SETTLED")
        if first=="withdraw":
            assert interim["status"]=="WITHDRAWN_BEFORE_SEND" and interim["quantity"]=="0.000000"
            assert interim["cash"]=="1000.00" and interim["reserved_cash"]=="0.00"
            assert branch["committed_event_order"]==["submit","withdraw"]
            branch["legacy_04_result"]="LEDGER_NOT_SETTLED even for no-send terminal with no fills"
            continue
        assert interim["status"]=="QUERY_ORIGINAL" and interim["reserved_cash"]=="106.00"
        assert branch["committed_event_order"]==["submit","claim","withdraw"]
        fill=["--fill-id","P1-LATE-4","--qty","4.000000","--price","10.00","--fee","1.00"]
        run.native("03_claim_first_original_fill",db,"advance","--target-id",tid,"--event-id","fill-late",
                   "--kind","fill","--at",OPEN,*fill)
        closed=run.native("03_claim_first_terminal",db,"advance","--target-id",tid,"--event-id","cancel-rest",
                   "--kind","cancel","--at",TERMINAL,keep="03_p1_claim_then_withdraw_closed.json")
        assert closed["status"]=="PARTIAL_REMAINDER_CANCELLED" and closed["reserved_cash"]=="0.00"
        assert run.native("03_claim_first_reopens",db,"lookup","--target-id",tid)==closed
        report=run.run("04_native_P1_report",P2/"replay.py","report-from-03","--manifest-sha256",manifest,"--ledger",
                       run.out/"03_p1_claim_then_withdraw_closed.json",keep="04_p1_legacy_report.json")
        assert (report["opening_nav"],report["closing_nav"],report["fees"])==("1000.00","999.00","1.00")
        assert event_types(db)==["submit","claim","withdraw","fill","cancel"]
        branch["terminal"]=closed
        branch["legacy_04_report"]=report
    db=run.out/"revision_cancel.sqlite3"
    run.native("03_original_for_real_01_revision",db,"submit","--target",run.out/"02_target.json")
    effect=revised["change"]["effective_at"]
    assert revised["change"]["supersedes"]==target["target"]["card_id"]
    no_send=run.native("03_actual_P1_01_revision_retires_bound_intent",db,"advance","--target-id",tid,"--event-id",
                        revised["change"]["replacement"],"--kind","withdraw","--at",effect)
    assert no_send["status"]=="WITHDRAWN_BEFORE_SEND" and no_send["reserved_cash"]=="0.00"
    run.native("03_open_after_01_revision_rejected",db,"advance","--target-id",tid,"--event-id","no-later-claim",
               "--kind","claim","--at",OPEN,code=1,reason="INTENT_TERMINAL")
    result["actual_01_revision_into_03"]={"original_target_id":tid,"effective_at":effect,"status":no_send["status"],
                                          "committed_events":event_types(db)}
    return result


def grid(run,target):
    out=run.out
    db=out/"continued_grid.sqlite3"
    context=["--market",MARKET,"--market-sha256",digest(MARKET)]
    tid=target["target_id"]
    account=target["target"]["account_id"]
    run.con("grid_day1_submit_native_p1_target",db,"submit","--target",out/"02_target.json",*context,"--context","day1")
    def advance(store,label,t_id,kind,at,*extra,**kw):
        return run.con(label,store,"advance","--target-id",t_id,"--event-id",label,"--kind",kind,"--at",at,*extra,**kw)
    advance(db,"grid_day1_claim",tid,"claim",OPEN)
    advance(db,"grid_day1_match1",tid,"match",OPEN,"--slice",1)
    advance(db,"grid_day1_match2",tid,"match",OPEN,"--slice",2)
    d1=advance(db,"grid_day1_cancel",tid,"cancel",TERMINAL)
    assert d1["quantity"]=="4.000000" and d1["cash"]=="959.00"
    hold_db=out/"unpriced_hold_observation.sqlite3"
    with closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as source, closing(sqlite3.connect(hold_db)) as dest:
        source.backup(dest)
    def prepared(day,label, prior, desired, **overrides):
        at=read(MARKET)["contexts"][day]["open_at"]
        body={**target["target"],"position_id":prior["ledger_id"],"market_fixture_sha256":digest(MARKET),
              "market_context_id":day,"target_quantity":desired,"decision_at":at[:10]+"T14:00:00Z",
              "earliest_execution_at":at,"expires_at":at[:10]+"T20:00:00Z",**overrides}
        ref=document(body)[1]
        return save(out/f"{label}_target.json",{"target_id":ref,"status":"TARGET","target":body}),ref,at
    hd, hid, at2=prepared("day2","hold",d1,"4.000000")
    missing=run.con("grid_unchanged_positive_position_terminal_without_mark",hold_db,"submit","--target",hd,*context,"--context","day2")
    assert missing["status"]=="NO_CHANGE" and missing["quantity"]=="4.000000" and missing["mark_price"] is None
    advance(hold_db,"grid_unchanged_position_opening_mark_has_no_normal_transition",hid,"claim",at2,code=2,reason="INTENT_TERMINAL")
    run.con("grid_export_unpriced_confirmed_position",hold_db,"history","--account",account,keep="03_unpriced_hold_book.json")
    run.run("grid_native_03_04_export_refuses_unpriced_position",EXEC/"for_04.py","export","--ledger",
            out/"03_unpriced_hold_book.json",code=1,reason="UNPRICED_CONFIRMED_POSITION")

    p2,id2,_=prepared("day2","withdraw_at_open",d1,"2.000000",sell_price_floor="10.50")
    run.con("grid_day2_submit",db,"submit","--target",p2,*context,"--context","day2")
    d2=advance(db,"grid_day2_withdraw_then_value_retained_position",id2,"withdraw",at2)
    assert (d2["status"],d2["quantity"],d2["cash"],d2["mark_price"],d2["net_asset_value"],d2["reserved_cash"])==(
        "WITHDRAWN_BEFORE_SEND","4.000000","959.00","11.00","1003.00","0.00")
    second,_,_=prepared("day2","same_open_changed_target",d2,"5.000000")
    run.con("grid_different_target_same_open_refused",db,"submit","--target",second,*context,"--context","day2",
            code=2,reason="SESSION_ALREADY_PROCESSED")
    p3,id3,at3=prepared("day3","next_open",d2,"5.000000",fee_cap="0.75")
    run.con("grid_next_open_after_no_send_closure",db,"submit","--target",p3,*context,"--context","day3")
    advance(db,"grid_day3_claim",id3,"claim",at3)
    d3=advance(db,"grid_day3_match1",id3,"match",at3,"--slice",1)
    assert d3["status"]=="FILLED" and d3["cash"]=="949.25" and d3["quantity"]=="5.000000"
    book=run.con("grid_native_history",db,"history","--account",account,keep="03_continuous_book.json")
    assert book["periods"]==[d1,d2,d3] and book["confirmed_through_seq"]==d3["event_upper_seq"]
    report=run.run("grid_native_04_report",CONTROL/"continuous_report.py",out/"03_continuous_book.json",
                   keep="04_continuous_report_and_ledger.json")["report"]
    assert [row["nav"] for row in report["valuations"]]==["1000.00","999.00","1003.00","994.25"]
    assert report["fees"]=="1.75"
    return {"book":book,"report":report,"same_session_changed_target":"SESSION_ALREADY_PROCESSED",
            "unpriced_no_change":{"shares":missing["quantity"],"cash":missing["cash"],"mark_price":missing["mark_price"],
                                  "mark_advance":"INTENT_TERMINAL","03_to_04_export":"UNPRICED_CONFIRMED_POSITION"}}


@contextmanager
def portal_api(run, db):
    cmd=[sys.executable,"-B",str(HERE.parent/"portal_api.py"),"--db",str(db),"serve","--port","0"]
    with subprocess.Popen(cmd,cwd=PROJECT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as process:
        try:
            address=get_line(process)
            assert address.startswith("http://127.0.0.1:")
            yield address
        finally:
            process.terminate()
            _,err=process.communicate(timeout=6)
            assert process.returncode==-15
            run.logs.append({"name":"native_local_feedback_http", "command":cmd, "exit_code":process.returncode,
                             "intentional_shutdown":True, "stderr":err})


def publish_feedback(run,target,p1):
    out=run.out
    pack=read(PACK/"fixture.json")["records"]
    opening=next(item["data"] for item in pack["position"] if item["id"]=="POS-FLAT")
    config=next(item["data"] for item in pack["config"] if item["id"]=="CONFIG-01")
    quote=next(item["data"] for item in pack["quote"] if item["id"]=="QUOTE-OPEN-10")
    closed=p1["terminal"]
    assert quote["open_price"]==closed["mark_price"] and quote["observed_at"]==OPEN
    points=[point({**opening,"cumulative_fees":"0.00","event_upper_seq":0}),
            point({**closed,"quote_id":"QUOTE-OPEN-10","cumulative_fees":closed["fees"]},quote["observed_at"])]
    basis=normalized(closed,closed,points)
    report=build_report(basis)
    assert report["closing_nav"]==p1["legacy_04_report"]["closing_nav"] and report["fees"]=="1.00"
    db=out/"p1_feedback.sqlite3"
    clock=["2026-12-07T19:59:00Z"]
    store=PortalHistory(db,clock=lambda:instant(clock[0]))
    fields=("account_id","strategy_id","currency","budget","max_order_qty","max_positions")
    store.save_draft("P1-W13-DRAFT",{key:config[key] for key in fields})
    store.activate("CONFIG-01","P1-W13-DRAFT",config["effective_at"])
    clock[0]=DECISION
    run_id="P1-W13-"+closed["ledger_id"]
    store.start_run(run_id,closed["account_id"],target["target"]["strategy_id"],DECISION,source_run_id=closed["ledger_id"])
    clock[0]=just_before(TERMINAL)
    try:
        store.publish(run_id,basis,closed)
    except ValueError as error:
        assert str(error)=="REPORT_INPUTS_NOT_AVAILABLE"
    else:
        raise AssertionError("04 allowed publication before inputs completed")
    assert store.history(run_id)["status"]=="awaiting_report"
    assert store.feedback(run_id,TERMINAL) is None
    release="2026-12-08T14:33:00Z"
    clock[0]=release
    published=store.publish(run_id,basis,closed)
    assert published==store.publish(run_id,basis,closed) and published["availability_clock"]=="injected_clock"
    assert timestamp(release)==published["feedback_available_at"]
    boundary={}
    for trial in range(2):
        with portal_api(run,db) as endpoint:
            for key, when in (("valuation",TERMINAL),("microsecond_before",just_before(release)),("first_available",release)):
                url=f"{endpoint}/api/performance/runs/{run_id}/feedback?"+urlencode({"decision_at":when})
                with urlopen(url,timeout=5) as res:
                    reply=json.load(res)
                if key=="first_available":
                    assert reply["feedback"]["report_id"] == report["report_id"] and reply["status"]=="available"
                    assert reply["feedback"]["valuation_as_of"]==timestamp(TERMINAL) and reply["feedback"]["scope"]=="synthetic_only"
                else:
                    assert reply=={"status":"not_yet_available"}
                if trial:
                    assert boundary[key]["data"]==reply
                else:
                    boundary[key]={"decision_at":when,"data":reply}
    history=PortalHistory(db).history(run_id)
    assert history["original_ledger"]==closed and history["performance"]==report
    save(out/"portal_p1_history.json",history)
    return {"source_p1_ledger_id":closed["ledger_id"],"real_04_legacy_report_nav_reproduced":True,
            "04_publish_before_input_complete":"REPORT_INPUTS_NOT_AVAILABLE",
            "publication":published,"feedback_http":boundary,"reopened_identical":True,"clock":"synthetic_scenario"}


def verify(out):
    assert out.is_relative_to(HERE) and not out.exists()
    out.mkdir(parents=True)
    input_paths={MAP/"V1.2全流程Goal.md",RESEARCH,SELECT/"receive_p1_scores.py",SELECT/"build_p1_target.py",
                 NATIVE,CONTINUOUS,MARKET,EXEC/"for_04.py",CONTROL/"continuous_report.py",EXEC/"verify_continuous.py",
                 HERE.parent/"history.py",HERE.parent/"portal_api.py",HERE.parent/"ledger_inputs.py",HERE.parent/"performance.py",
                 P2/"replay.py",P2/"run_p1_chain.py",P2/"one_command_run_002/result.json",P2/"one_command_run_002/02_target.json",
                 CONTROL/"continuous_run_002/result.json",CONTROL/"continuous_run_002/rejections.json",
                 *(PACK/i for i in ("manifest.json","verify.py","fixture.json","contract.schema.json","expected.json"))}
    hashes={str(path):digest(path) for path in sorted(input_paths)}
    run=Runner(out)
    manifest=digest(PACK/"manifest.json")
    assert manifest=="58b36d4dbd6e0d7a233341bcdfd35fe65a5ed1d2bef2ac20e9ee1860c74685d9"
    target,revised=upstream(run,manifest)
    race_rows=legacy_races(run,target,revised,manifest)
    report=publish_feedback(run,target,race_rows["claim"])
    g=grid(run,target)
    assert all(digest(Path(path))==value for path,value in hashes.items())
    outcome={"status":"ISSUES","verification_status":"PASS_P1_NATIVE_BOUNDARIES_WITH_GAPS",
             "scope":"synthetic_only","verified_at_melbourne":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
             "existing_baseline":{"P2":"sequential partial/unknown/restart and legacy Portal report",
                                  "continuous_run_002":"three periods, sequential book, original synthetic feedback latency",
                                  "not_recounted_as_novel":True},
             "p1_01_02_03_additions":{"candidate_empty_and_revised_value_no_intent":True,
                                     "score_before_and_at_first_cutoff":True,
                                     "native_withdrawal_from_bound_01_revision":race_rows["actual_01_revision_into_03"]},
             "p1_races":race_rows,"p1_report_feedback":report,"grid_report":g["report"],
             "continuous_same_open_collision":g["same_session_changed_target"],
             "continuous_unpriced_no_change":g["unpriced_no_change"],
             "source_hashes_before_after":hashes,"commands":run.logs,
             "exit_counts":dict(Counter(row["exit_code"] for row in run.logs))}
    save(out/"verification.json",outcome)
    print(json.dumps({"status":outcome["status"],"verification_status":outcome["verification_status"],
                      "native_command_count":len(run.logs),"exit_counts":outcome["exit_counts"],
                      "grid_nav":g["report"]["closing_nav"],"verification":str(out/"verification.json")},ensure_ascii=False))


if __name__ == "__main__":
    if sys.argv[1]=="--native-trace":
        native_trace(sys.argv[2],sys.argv[3:])
    else:
        verify(Path(sys.argv[1]).resolve())
