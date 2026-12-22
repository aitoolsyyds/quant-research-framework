"""Reopen a real stopped daily-close worker at the checkpoint/publication boundary."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave17"))
from verify_wave17 import PROJECT, PORTAL, FOREGROUND, OLD_MANIFEST, ENV, mirror_worker, write


AT = "2021-11-26T18:15:00Z"
AT_CANONICAL = "2021-11-26T18:15:00.000000Z"
HTTP = build_opener(ProxyHandler({}))
# Test-only entry preserves the real original worker module and calls its existing pause seam.
FAULT_WORKER = """import argparse
import json
import os
from pathlib import Path
import signal
from worker_original import PLAN, drain, load_plan

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("verb", choices=["drain"])
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--through", required=True)
    parser.add_argument("--limit", type=int, required=True)
    args = parser.parse_args()

    def stop_after_ledger(key):
        marker = args.state.parent / "owned_crash_marker.json"
        if key != "half-day-price-overdue" or marker.exists():
            return
        marker.write_text(json.dumps({"native_worker_pid": os.getpid(), "event": key}))
        signal.pause()

    print(json.dumps(drain(args.state, args.through, args.limit, PLAN, after_apply=stop_after_ledger)))
"""


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def sql(path, query):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.5)) as db:
        return db.execute(query).fetchall()


def earlier(at):
    return (datetime.fromisoformat(at) - timedelta(microseconds=1)).isoformat()


def messages(path):
    return sql(path, "SELECT event_id,delivered_at,body,digest FROM inbox ORDER BY event_id")


def verify(out, baseline):
    out.mkdir()
    native, pins = mirror_worker(out)
    official_schedule = FOREGROUND / "close_schedule.py"
    original = native / "close_schedule.py"
    candidate = native / "close_schedule_candidate.py"
    shutil.copyfile(official_schedule, original)
    pins[str(official_schedule)] = digest(official_schedule)
    if not baseline:
        shutil.copyfile(HERE / "close_schedule_candidate.py", candidate)
    commands, requests = [], []

    def note(label, argv, pid, rc, stdout, stderr):
        (out/f"{label}.stdout").write_text(stdout)
        (out/f"{label}.stderr").write_text(stderr)
        commands.append({"label":label,"argv":argv,"pid":pid,"exit_code":rc})

    def command(label, argv, expected=0):
        with subprocess.Popen(argv,cwd=PROJECT,env=ENV,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as child:
            stdout, stderr = child.communicate(timeout=35)
            note(label,argv,child.pid,child.returncode,stdout,stderr)
        assert child.returncode == expected, (label,stdout,stderr)
        return stdout, stderr

    def schedule_argv(path, state, at=AT, through=AT, maximum="5"):
        return [sys.executable,"-B",str(path),"run","--state",str(state),"--historical-start",at,
                "--through",through,"--rate","86400","--max-invocations",maximum]

    def schedule(label, path, state, at=AT, through=AT, expected=0, maximum="5"):
        stdout, _ = command(label,schedule_argv(path,state,at,through,maximum),expected)
        return [json.loads(line) for line in stdout.splitlines()]

    def native_host(label, state, *args, expected=0):
        result = command(label,[sys.executable,"-B",str(native/"close_host.py"),*args,"--state",str(state)],expected)
        return json.loads(result[0] if expected==0 else result[1])

    def native_inbox(label, path):
        result,_ = command(label,[sys.executable,"-B",str(native/"local_delivery.py"),"read","--db",str(path)])
        return json.loads(result)

    @contextmanager
    def portal(label, worker=None, inbox=None):
        argv=[sys.executable,"-B",str(PORTAL/"serve.py"),"--port","0","--state-dir",str(out/(label+"_state")),
              "--research-close-source",str(OLD_MANIFEST)]
        if worker:
            argv += ["--research-close-worker-db",str(worker),"--research-close-inbox-db",str(inbox)]
        with subprocess.Popen(argv,cwd=PORTAL,env=ENV,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as child:
            try:
                assert select.select([child.stdout],[],[],8)[0]
                address=child.stdout.readline()
                yield int(address.split("127.0.0.1:")[1].split("/")[0])
            finally:
                child.terminate()
                stdout,stderr=child.communicate(timeout=8)
                note(label,argv,child.pid,child.returncode,address+stdout,stderr)

    def get(port, endpoint, **query):
        path=endpoint+("?" + urlencode(query) if query else "")
        try:
            r=HTTP.open(f"http://127.0.0.1:{port}{path}",timeout=8)
        except HTTPError as error:
            r=error
        with r:
            body=r.read()
            result=json.loads(body) if r.headers.get_content_type()=="application/json" else body.decode()
            requests.append({"target":path,"status":r.status,"sha256":sha256(body).hexdigest()})
            return r.status,result

    def files(state):
        return (state/"worker_state/worker.sqlite3",state/"worker_state/close.sqlite3",state/"inbox.sqlite3",state/"host.sqlite3")

    def hard_stop_worker(state, path, label, expected):
        main = native/"worker.py"
        untouched = native/"worker_original.py"
        if not untouched.exists():
            shutil.copyfile(main,untouched)
        main.write_text(FAULT_WORKER)
        assert digest(untouched)==pins[str(FOREGROUND/"worker.py")]
        argv=schedule_argv(path,state)
        logfile,errfile=out/(label+".live"),out/(label+".live.err")
        try:
            with logfile.open("w") as trace,errfile.open("w") as error:
                with subprocess.Popen(argv,cwd=PROJECT,env=ENV,stdout=trace,stderr=error,text=True) as child:
                    marker=state/"owned_crash_marker.json"
                    deadline=time.monotonic()+10
                    while True:
                        assert child.poll() is None and time.monotonic()<deadline,logfile.read_text()
                        if marker.is_file():
                            try:
                                fault=json.loads(marker.read_text())
                                break
                            except json.JSONDecodeError:
                                pass
                        time.sleep(0.02)
                    worker, close, inbox, host=files(state)
                    native_pid=fault["native_worker_pid"]
                    observed,=sql(host,"SELECT host_pid,child_pid,phase,through FROM invocations ORDER BY id DESC LIMIT 1")
                    assert observed[1:]==(native_pid,"worker",AT_CANONICAL),observed
                    assert sql(worker,"SELECT event_key FROM worker_receipts ORDER BY ordinal")==[("thanksgiving-non-trading",)]
                    before={"native_worker_pid":native_pid,"native_host_pid":observed[0],
                            "scheduler_pid":child.pid,"close_sha256":digest(close),
                            "prior_inbox":messages(inbox)}
                    os.kill(native_pid,signal.SIGKILL)
                    assert child.wait(timeout=18)==expected,(logfile.read_text(),errfile.read_text())
                note(label,argv,child.pid,child.returncode,logfile.read_text(),errfile.read_text())
        finally:
            shutil.copyfile(untouched,main)
        assert digest(main)==pins[str(FOREGROUND/"worker.py")]
        before["scheduler_trace"]=[json.loads(line) for line in logfile.read_text().splitlines()]
        return before

    state=native/"reopen_state"
    holiday="2021-11-25T21:15:00Z"
    schedule("initial_native_holiday",original,state,holiday,holiday)
    worker,close,inbox,host=files(state)
    first=native_inbox("initial_native_inbox",inbox)
    assert len(first["messages"])==21 and first["pending"]==0
    first_at,=sql(worker,"SELECT published_at FROM worker_receipts WHERE ordinal=1")[0]
    interrupted=hard_stop_worker(state,original,"old_schedule_native_worker_killed",2)
    red=native_host("old_host_failure_state",state,"check")
    assert red["status"]=="failed" and red["last_invocation"]["phase"]=="failed"
    assert red["last_invocation"]["result"]["error"]=="WORKER_FAILED_EXIT_-9"
    assert digest(close)==interrupted["close_sha256"]
    assert messages(inbox)==interrupted["prior_inbox"]
    denial=schedule("old_schedule_reopen_refusal",original,state,expected=1)
    assert denial[-1]["reason"]=="SCHEDULE_NATIVE_HOST_REQUIRES_REPAIR"
    assert sql(worker,"SELECT event_key FROM worker_receipts ORDER BY ordinal")==[("thanksgiving-non-trading",)]
    if baseline:
        write(out/"baseline.json",{"status":"EXPECTED_FAILURE","observed":red,
                                  "commands":commands,"candidate_expected":"resume native worker at same cutoff"})
        return

    with portal("official_portal_failed_worker",worker,inbox) as port:
        seed_status,original_prior=get(port,"/api/research-close-worker",reported_at=first_at)
        assert seed_status==200 and original_prior["completed"]==1
        assert get(port,"/api/research-close-worker",reported_at=red["last_invocation"]["ended_at"])[1]["completed"]==1
        code,body=get(port,"/apps/web/research-close-local-inbox")
        assert code==200 and "本机已送达</dt><dd>21" in body

    recovered=schedule("new_schedule_automatic_reopen",candidate,state)
    assert [row["verb"] for row in recovered if row["event"]=="dispatch_due"]==["restart"]
    assert digest(close)==interrupted["close_sha256"]
    checkpoint=next(row for row in recovered if row["event"]=="checkpoint_readback")
    assert checkpoint["result"]["worker"]["completed_now"]==["half-day-price-overdue"]
    recovered_number,=sql(worker,"SELECT COUNT(*) FROM worker_receipts")[0]
    assert recovered_number==2
    close_after=json.loads(sql(close,"SELECT body FROM observations WHERE week='2021-11-22' ORDER BY sequence DESC LIMIT 1")[0][0])
    assert close_after["weekly"]["status"]=="receipt_delayed" and "closing_nav" not in close_after["weekly"]
    assert close_after["weekly"]["last_session_close_at_utc"]=="2021-11-26T18:00:00Z"
    assert close_after["weekly"]["vendor_historical_arrived_at_utc"] is None
    second_at,=sql(worker,"SELECT published_at FROM worker_receipts WHERE ordinal=2")[0]
    fresh=native_inbox("native_inbox_after_worker_recovery",inbox)
    assert len(fresh["messages"])>21 and fresh["messages"][:21]==first["messages"]

    # Exercise a second failure with the candidate process still present and one bounded retry.
    running=native/"same_launch_state"
    schedule("candidate_holiday_first_batch",candidate,running,holiday,holiday)
    automatic=hard_stop_worker(running,candidate,"candidate_native_worker_recovers_in_same_launch",0)
    trace=automatic["scheduler_trace"]
    assert [row["verb"] for row in trace if row["event"]=="dispatch_due"]==["run-once","restart"]
    assert [row["exit_code"] for row in trace if row["event"]=="native_host_exit"]==[1,0]
    assert all(sql(path,q) for path,q in [(files(running)[0],"SELECT * FROM worker_receipts WHERE ordinal=2")])
    assert digest(files(running)[1])==automatic["close_sha256"]

    unrepairable=native/"unrepairable_state"
    schedule("fatal_guard_initial_native_state",candidate,unrepairable,holiday,holiday)
    _, corrupted_close, retained_inbox, _ = files(unrepairable)
    original_inbox = digest(retained_inbox)
    with closing(sqlite3.connect(corrupted_close)) as connection, connection:
        connection.execute("DROP TABLE observations")
    blocked_once=schedule("fatal_worker_error_not_auto_restarted",candidate,unrepairable,expected=2)
    assert [r["verb"] for r in blocked_once if r["event"]=="dispatch_due"]==["run-once"]
    assert not any(r["event"]=="worker_restart_pending" for r in blocked_once)
    blocked_again=schedule("non_signal_failure_requires_repair_on_reopen",candidate,unrepairable,expected=1)
    assert blocked_again[-1]["reason"]=="SCHEDULE_NATIVE_HOST_REQUIRES_REPAIR"
    assert digest(retained_inbox)==original_inbox

    finished=schedule("complete_frozen_five_checkpoints",candidate,state,"2021-12-03T21:16:00Z","2021-12-03T21:16:00Z")
    assert finished[-1]["status"]=="plan_completed"
    final=native_inbox("final_native_inbox_read",inbox)
    assert final["pending"]==0 and len(final["messages"])==33 and final["messages"][:21]==first["messages"]
    latest={}
    for body, in sql(close,"SELECT body FROM observations ORDER BY sequence"):
        row=json.loads(body);latest[row["week"]]=row
    weeks, days=len(latest),sum(len(row["sessions"]) for row in latest.values())
    assert (weeks,days)==(5,24)
    assert all(x["weekly"]["status"]=="ready" and all(d["status"]=="ready" for d in x["sessions"]) for x in latest.values())
    new_at,=sql(worker,"SELECT published_at FROM worker_receipts WHERE ordinal=5")[0]
    with portal("official_portal_with_completed_ledger",worker,inbox) as port:
        assert get(port,"/api/research-close-worker",reported_at=first_at)==(200,original_prior)
        assert get(port,"/api/research-close-worker",reported_at=earlier(second_at))[1]["completed"]==1
        second=get(port,"/api/research-close-worker",reported_at=second_at)[1]
        assert second["completed"]==2 and second["events"][-1]["live_vendor_arrived_at_utc"] is None
        early_summary=[r for r in second["events"][-1]["checkpoint"]["weeks"] if r["week"]=="2021-11-22"][0]
        assert early_summary["status"]=="receipt_delayed" and "closing_nav" not in early_summary
        assert get(port,"/api/research-close-worker",reported_at=earlier(new_at))[1]["completed"]==4
        assert get(port,"/api/research-close-worker",reported_at=new_at)[1]["completed"]==5
        code,body=get(port,"/apps/web/research-close-local-inbox")
        assert code==200 and "本机已送达</dt><dd>33" in body and "外部通知</dt><dd>未启用" in body
        assert get(port,"/api/research-close",strategy="combined",period="day",date="2026-12-04",
                   reported_at=new_at)==(404,{"error":"CLOSE_PERIOD_NOT_COVERED"})

    live_state=native/"reject_current_market"
    live_cutoff="2026-12-04T21:15:00Z"
    live=native_host("native_reject_outside_pinned_calendar",live_state,"run-once","--through",live_cutoff,expected=1)
    assert live["error"]=="ONLY_VERIFIED_HISTORICAL_CUTOFF_ALLOWED"
    assert not any(path.exists() for path in files(live_state)[:3])
    refused=schedule("scheduler_reject_outside_pinned_calendar",candidate,native/"reject_current_schedule",
                     live_cutoff,live_cutoff,expected=1)
    assert refused[-1]["reason"]=="ONLY_VERIFIED_HISTORICAL_CUTOFF_ALLOWED"
    sealed={str(path):digest(path) for path in files(state)}
    repeat=schedule("completed_state_reopen_without_dispatch",candidate,state,"2021-12-03T21:16:00Z","2021-12-03T21:16:00Z")
    assert repeat[-1]["status"]=="plan_completed" and not any(row["event"]=="native_host_started" for row in repeat)
    assert all(digest(Path(p))==d for p,d in sealed.items())
    assert all(digest(Path(p))==d for p,d in pins.items())
    assert sql(close,"SELECT COUNT(*) FROM inbox")==[(0,)]
    write(out/"verification.json",{"status":"PASS","commands":commands,"requests":requests,
                                  "worker_kill":{"old_source":{k:v for k,v in interrupted.items() if k.endswith("_pid")},
                                                 "candidate_source":{k:v for k,v in automatic.items() if k.endswith("_pid")},
                                                 "worker_signal":9,"host_old_exit":1},
                                  "worker_result_before_fix":red,"worker_after_reopen":checkpoint["result"],
                                  "non_signal_failure_remains_terminal":True,
                                  "historical_without_future_backfill":{"older_at":first_at,"retry_available":second_at,
                                                                      "archive_available":new_at},
                                  "live_rejections":{"host":live,"portal":"CLOSE_PERIOD_NOT_COVERED"},
                                  "checks":{"ready_weeks":weeks,"ready_days":days,"receiver":len(final["messages"]),
                                            "external":0,"clocks":"bounded_history_and_wall_clock_utc"},
                                  "source_pins":pins,"unchanged_final_state":sealed})
    

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("output",type=Path)
    p.add_argument("--baseline",action="store_true")
    args=p.parse_args()
    out=args.output.resolve()
    assert out.parent==HERE
    verify(out,args.baseline)
