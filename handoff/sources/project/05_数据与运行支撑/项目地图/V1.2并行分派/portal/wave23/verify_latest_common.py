"""Recheck the latest common close through original Portal and bounded loopback receipt."""
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler, Request

import pyarrow.parquet as pq

from latest_common_snapshot import HERE, PROJECT, NATIVE, SEALED, PUBLISHED, PORTAL, ACTUAL, digest

sys.path.insert(0,str(HERE.parent/"wave17"))
from verify_wave17 import ENV, OLD_MANIFEST, mirror_worker, write


DAY="2026-12-07"
SCOPE_CUTOFF="2026-12-07T21:15:00Z"
PAGE="/apps/web/research-close-local-inbox"
RECEIVER="/api/research-close-local-inbox"
HTTP=build_opener(ProxyHandler({}))


def earlier(at):
    return (datetime.fromisoformat(at)-timedelta(microseconds=1)).isoformat()


def data(path):
    return json.loads(path.read_bytes())


def run(output):
    output.mkdir()
    native, pinned=mirror_worker(output)
    state=native/"approved_worker_state"
    state.mkdir()
    for name in ("worker.sqlite3","close.sqlite3","worker.lock"):
        source=PUBLISHED/"worker_state"/name
        pinned[str(source)]=digest(source)
        shutil.copyfile(source,state/name)
    original_inbox=PUBLISHED/"inbox.sqlite3"
    pinned[str(original_inbox)]=digest(original_inbox)
    inbox=native/"isolated_inbox.sqlite3"
    pinned.update({str(p):digest(p) for p in (PORTAL/"serve.py",
         PORTAL/"domains/historical_performance/close_inbox.py",
         PORTAL/"domains/historical_performance/close_inbox_period.py",OLD_MANIFEST,
         SEALED/"03.sqlite3",SEALED/"04_report.json",SEALED/"close_bundle.json")})
    commands, requests=[],[]

    def record(label, argv, cwd, proc, stdout, stderr):
        commands.append({"label":label,"argv":argv,"cwd":str(cwd),"native_pid":proc.pid,"exit_code":proc.returncode})
        (output/(label+".stdout")).write_text(stdout)
        (output/(label+".stderr")).write_text(stderr)

    def command(label, argv, *, expected=0, cwd=PROJECT, error_output=False):
        with subprocess.Popen(argv,cwd=cwd,env=ENV,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as proc:
            stdout,stderr=proc.communicate(timeout=30)
            record(label,argv,cwd,proc,stdout,stderr)
        assert proc.returncode==expected,(label,stdout,stderr)
        return json.loads(stderr if error_output else stdout)

    def delivery(label, *args, expected=0, error_output=False):
        return command(label,[sys.executable,"-B",str(native/"local_delivery.py"),*map(str,args)],
                       expected=expected,error_output=error_output)

    @contextmanager
    def service(label, argv, cwd):
        with subprocess.Popen(argv,cwd=cwd,env=ENV,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as proc:
            address=""
            try:
                assert select.select([proc.stdout],[],[],8)[0]
                address=proc.stdout.readline()
                yield int(address.split("127.0.0.1:")[1].split("/")[0])
            finally:
                if proc.poll() is None:
                    proc.terminate()
                stdout,stderr=proc.communicate(timeout=8)
                record(label,argv,cwd,proc,address+stdout,stderr)

    def request(port, path, query=None, *, body=None):
        target=path+("?" + urlencode(query) if query else "")
        data=json.dumps(body).encode() if body is not None else None
        headers={"Content-Type":"application/json"} if data else {}
        try:
            resp=HTTP.open(Request(f"http://127.0.0.1:{port}"+target,data=data,headers=headers),timeout=8)
        except HTTPError as error:
            resp=error
        with resp:
            raw=resp.read()
            result=json.loads(raw) if resp.headers.get_content_type()=="application/json" else raw.decode()
            requests.append({"route":target,"code":resp.status,"sha256":sha256(raw).hexdigest(),
                             "response":result if isinstance(result,dict) else None})
            return resp.status,result

    current=command("real_clock_dec7_preflight",[sys.executable,"-B",str(HERE.parent/"wave22/live_close_preflight.py"),
                      "--session",DAY])
    assert current["state"]=="past_deadline_sources_unbound" and not current["financial_output"]
    assert current["actual_current_late_mark_observed"] is False
    stock=PROJECT/"因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/clean/stocks.parquet"
    p=pq.ParquetFile(stock)
    dates=[p.metadata.row_group(i).column(p.schema.names.index("date")).statistics.max
           for i in range(p.num_row_groups)]
    assert max(dates)=="2026-11-27" and not ACTUAL.is_file()

    match=command("exact_original_common_join",[sys.executable,"-B",str(HERE/"latest_common_snapshot.py")])
    assert match["calendar"]["date"]=="2021-12-03" and match["event_upper_seq"]==1
    assert match["closing_nav"]=="964.33" and match["range"]["ready_dailies"]==24
    assert match["range"]["same_day_and_week_closes"]==5
    live_join=command("reject_requested_current_session_join",[
        sys.executable,"-B",str(HERE/"latest_common_snapshot.py"),"--session",DAY],expected=2)
    assert live_join["reason"]=="NO_APPROVED_COMMON_SNAPSHOT_FOR_REQUESTED_SESSION"
    native_03=command("current_default_03_source_unavailable",[sys.executable,"-B","-m","domains.user_config.replay",
                     "--policy-db",str(ACTUAL),"read","--run-id",match["run_id"]],expected=2,cwd=PORTAL)
    assert native_03["reason"]=="CANONICAL_POLICY_DATABASE_REQUIRED"
    refused=command("original_current_eod_host_still_rejects",[sys.executable,"-B",str(native/"close_host.py"),
                    "run-once","--state",str(native/"current_eod"),"--through",SCOPE_CUTOFF],expected=1,error_output=True)
    assert refused["error"]=="ONLY_VERIFIED_HISTORICAL_CUTOFF_ALLOWED"
    assert not (native/"current_eod/worker_state").exists()

    exposed=delivery("published_candidates_stage_only","sync","--worker-state",state,"--db",inbox)
    assert exposed["new_staged"]==33 and exposed["batch"]["checkpoint_sha256"]==match["checkpoint_sha256"]
    pending=delivery("initial_isolated_inbox","read","--db",inbox)
    assert pending["pending"]==33 and pending["messages"]==[]
    stable_day_and_week={}
    with service("original_portal", [sys.executable,"-B",str(PORTAL/"serve.py"),"--port","0","--state-dir",
                  str(output/"portal_state"),"--research-close-source",str(OLD_MANIFEST),
                  "--research-close-worker-db",str(state/"worker.sqlite3"),
                  "--research-close-inbox-db",str(inbox)],PORTAL) as web:
        assert request(web,"/api/research-close",{"strategy":"combined","period":"day","date":DAY,
                        "reported_at":current["wall_observed_at"]})==(404,{"error":"CLOSE_PERIOD_NOT_COVERED"})
        for period,item,available in (
            ("day",match["day_notice"],match["first_published_day_utc"]),
            ("week",match["week_notice"],match["first_published_week_utc"]),
        ):
            previous_code,previous=request(web,PAGE,{"event_id":item["event_id"],"reported_at":earlier(available)})
            ready_code,ready=request(web,PAGE,{"event_id":item["event_id"],"reported_at":available})
            assert previous_code==ready_code==200 and "期末净值</dt>" not in previous
            assert "期末净值</dt><dd>964.33 USD" in ready
            assert match["original_04_report_id"] in ready and match["ledger_snapshot_id"] in ready
            assert "本周期账本事件上界</dt><dd>1" in ready
            assert "本周期账本事件上界</dt><dd>3" not in ready
            (output/f"portal_{period}_before.html").write_text(previous)
            (output/f"portal_{period}_at.html").write_text(ready)
            stable_day_and_week[period]=(item,available,ready)
        _,between=request(web,PAGE,{"event_id":match["week_notice"]["event_id"],
                                   "reported_at":match["first_published_day_utc"]})
        assert "逾期" in between and "期末净值</dt>" not in between
        assert request(web,PAGE,{"event_id":match["day_notice"]["event_id"],"strategy":"combined"})[0]==400

        with service("original_receiver", [sys.executable,"-B",str(native/"local_delivery.py"),"serve",
                      "--db",str(inbox),"--port","0","--seconds","25","--max-requests","14"],PROJECT) as port:
            day_notice,week_notice=(match[k] for k in ("day_notice","week_notice"))
            assert request(port,RECEIVER,body={"event_id":day_notice["event_id"],
                          "notice_sha256":week_notice["sha256"]})==(409,{"error":"NOTICE_HASH_OR_CHANNEL_MISMATCH"})
            wrong=delivery("unregistered_notice_refused","relay","--worker-state",state,"--port",port,"--limit",1,
                           "--event-id",match["run_id"],expected=1,error_output=True)
            assert wrong["error"]=="NOTICE_NOT_IN_APPROVED_SOURCE"
            assert delivery("after_denials_no_delivery","read","--db",inbox)["messages"]==[]
            accepted={}
            for name,pair in (("day",day_notice),("week",week_notice)):
                args=("relay","--worker-state",state,"--port",port,"--limit",1,"--event-id",pair["event_id"])
                sent=delivery("receive_"+name+"_native",*args)
                assert sent["new_persisted"]==1 and sent["channel"]=="portal_local_inbox"
                received=sent["results"][0]["receipt"]
                assert received["notice_sha256"]==pair["sha256"]
                assert datetime.fromisoformat(received["delivered_at"])>=datetime.fromisoformat(stable_day_and_week[name][1])
                accepted[name]=received
                again=delivery("replay_"+name+"_native",*args)
                assert again["new_persisted"]==0 and again["results"][0]["receipt"]==received
        reopened=delivery("native_inbox_after_receiver_exit","read","--db",inbox)
        assert reopened["pending"]==31 and len(reopened["messages"])==2
        assert {row["receipt"]["event_id"]:row["receipt"] for row in reopened["messages"]}=={
            row["event_id"]:row for row in accepted.values()}
        status,html=request(web,PAGE)
        assert status==200 and "本机已送达</dt><dd>2" in html and "本机待送达</dt><dd>31" in html
        assert "外部通知</dt><dd>未启用" in html
        for name,(item,available,prior) in stable_day_and_week.items():
            assert request(web,PAGE,{"event_id":item["event_id"],"reported_at":available})==(200,prior)
        (output/"isolated_after_local_receipts.html").write_text(html)

    bad_state=native/"bad_checkpoint"
    shutil.copytree(state,bad_state)
    with (bad_state/"close.sqlite3").open("ab") as stream:
        stream.write(b"unsealed-negative-probe")
    bad_db=native/"must_not_write.sqlite3"
    denied=delivery("bad_checkpoint_cannot_stage","sync","--worker-state",bad_state,"--db",bad_db,
                    expected=2,error_output=True)
    assert denied["error"]=="WORKER_CHECKPOINT_AWAITS_PUBLISHED_RECEIPT" and not bad_db.exists()
    assert all(digest(Path(p))==h for p,h in pinned.items())
    with closing(sqlite3.connect(original_inbox.as_uri()+"?mode=ro",uri=True)) as source:
        assert source.execute("SELECT COUNT(*) FROM inbox").fetchone()==(33,)

    write(output/"verification.json",{"status":"PASS_APPROVED_HISTORICAL_CONTROL",
        "business_date_current":DAY,"current_close":{"preflight":current,"scoped_join_denial":live_join,
          "native_03":native_03,"native_close_host":refused,"portal_http":404,"stock_archive_latest_date":max(dates)},
        "common":match,"original_source_sha256_before_after":pinned,"commands":commands,"requests":requests,
        "isolated_local_receipts":accepted,"local_staged_before":33,"local_pending_after":31,
        "repeated_receipt_new_records":0,"external_notifications_sent":0,
        "bad_checkpoint_denial":denied,"original_inbox_preserved_at_33":True})


if __name__=="__main__":
    out=Path(sys.argv[1]).resolve()
    assert out.parent==HERE
    run(out)
