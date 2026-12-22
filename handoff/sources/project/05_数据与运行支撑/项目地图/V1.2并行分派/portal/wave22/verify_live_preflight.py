"""Read back current market-scope gaps through the original 03/04 and Portal."""
from contextlib import closing, contextmanager
import json
from pathlib import Path
import re
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler

import pyarrow.parquet as pq

from live_close_preflight import HERE, PROJECT, PORTAL, EXEC, AUTH, REVIEW, digest, instant

sys.path.insert(0, str(HERE.parent / "wave17"))
from verify_wave17 import ENV, OLD_MANIFEST, mirror_worker, write


DAY="2026-12-07"
NEXT="2026-12-08"
CORE="2026-12-07T21:00:00Z"
DUE="2026-12-07T21:15:00Z"
HTTP=build_opener(ProxyHandler({}))
CONTROL=HERE.parents[2]/"V1.2中控联调/portal_canonical_acceptance/admitted_history_readback_v2"
ORIGINAL_WMT=EXEC/"moderator_continuation_run_01"
DATA=PROJECT/"因子研究与量化选股/研究数据"


def load(path):
    return json.loads(path.read_bytes())


def sql(path, statement, parameters=()):
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=2)) as conn:
        return conn.execute(statement,parameters).fetchall()


def price_sources():
    stock_dir=DATA/"Sharadar全历史_2026-12-01"
    metadata=pq.ParquetFile(stock_dir/"clean/stocks.parquet").metadata
    input_fields=metadata.schema.names
    stats=[metadata.row_group(i).column(input_fields.index("date")).statistics for i in range(metadata.num_row_groups)]
    maximum=max(x.max for x in stats)
    old=DATA/"纳斯达克免费数据获取_2026-11-30/raw/kibot"
    kibot={}
    for mode in ("raw","split"):
        path=old/mode/"WMT.csv"
        kibot[mode]={"path":str(path),"sha256":digest(path),
                     "last_line_date":path.read_text().splitlines()[-1].split(",")[0]}
    assert maximum=="2026-11-27" and all(row["last_line_date"]=="11/27/2026" for row in kibot.values())
    return {"stocks_latest_market_day":maximum,"stocks_footer_columns":input_fields,
            "stocks_download_receipt_sha256":digest(stock_dir/"download_manifest.json"),
            "stocks_source_access_evidence_sha256":digest(stock_dir/"DATA_HANDOFF.md"),
            "kibot":kibot,"matched_requested_session":False,"current_provider_arrival_receipt":None}


def verify(output):
    output.mkdir()
    commands,queries=[],[]
    def child(label, argv, *, cwd=PROJECT, expected=0):
        with subprocess.Popen(argv,cwd=cwd,env=ENV,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as process:
            stdout,stderr=process.communicate(timeout=32)
            commands.append({"label":label,"argv":argv,"cwd":str(cwd),"pid":process.pid,"exit_code":process.returncode})
        (output/(label+".stdout")).write_text(stdout)
        (output/(label+".stderr")).write_text(stderr)
        assert process.returncode==expected,(label,stdout,stderr)
        return stdout,stderr

    def gate(label, date, *args, expected=0):
        return json.loads(child(label,[sys.executable,"-B",str(HERE/"live_close_preflight.py"),
                                        "--session",date,*args],expected=expected)[0])

    due=gate("wall_dec7_elapsed_no_inputs",DAY)
    before=gate("wall_dec8_before_its_real_close",NEXT)
    late=gate("historical_late_notice_denied_for_dec7",DAY,"--historical-late-control")
    holiday=gate("calendar_christmas_closed","2026-12-25")
    early=gate("calendar_dec24_half_day","2026-12-24")
    outside=gate("calendar_dec28_is_boundary_anchor_only","2026-12-28",expected=2)
    assert due["state"]=="past_deadline_sources_unbound" and before["state"]=="before_close"
    assert instant(before["wall_observed_at"])<instant(before["session"]["close_at"])
    assert instant(due["wall_observed_at"])>instant(DUE) and due["session"]["close_at"]==CORE
    assert late["state"]=="wrong_scope_or_session_for_current_close" and late["historical_vendor_arrived_at"] is None
    assert late["current_receipt_classification"]=="unconfirmed"
    assert holiday["state"]=="non_trading_day" and early["session"]["close_at"]=="2026-12-24T18:00:00Z"
    assert outside["reason"]=="SESSION_OUTSIDE_REVIEWED_NYSE_CALENDAR"
    assert not any(row["financial_output"] or row["notification_emitted"] for row in (due,before,late,holiday,early))

    # Reopen the approved real-symbol historical 03 and 04 controls.
    state=CONTROL/"state"
    policies=state/"policies.sqlite3"
    admitted=state/"admitted_history.sqlite3"
    pinned={str(p):digest(p) for p in (policies,admitted,AUTH,REVIEW,OLD_MANIFEST,PORTAL/"serve.py",
                 PORTAL/"domains/user_config/replay.py",PORTAL/"domains/historical_performance/admitted.py",
                 EXEC/"close_host.py",EXEC/"close_schedule.py",EXEC/"historical_plan.json")}
    actual_known=[]
    keys=sql(policies,"SELECT run_id FROM replay_admissions ORDER BY run_id")
    assert keys
    for number,(run_id,) in enumerate(keys,1):
        text,_=child(f"historical_native_03_read_{number}",
                     [sys.executable,"-B","-m","domains.user_config.replay",
                      "--policy-db",str(policies),"read","--run-id",run_id],cwd=PORTAL)
        original=json.loads(text)
        book=original["book"]
        last=book["events"][-1]
        assert last["kind"]=="liquidate" and str(last["as_of"])[:10]<DAY
        assert original["admission"]["run_id"]==run_id and book["run_id"]==run_id
        report=None
        row=sql(admitted,"SELECT id FROM portal_records WHERE kind='run' AND id=?",("history-"+run_id,))
        if row:
            text,_=child(f"historical_native_04_read_{number}",
                         [sys.executable,"-B","-m","domains.historical_performance.admitted",
                          "--state-dir",str(state),"read","--source-run-id",run_id],cwd=PORTAL)
            detail=json.loads(text)
            assert detail["status"]=="available"
            report=detail["report"]
            assert report["source_ledger_id"]==last["ledger_id"] and report["valuation_as_of"][:10]<DAY
        actual_known.append({"strategy":book["config"]["strategy_id"],"scope":book["config"]["scope"],
                             "run_id":run_id,"admitted_at":original["admission"]["admitted_at"],
                             "last_market_event":last["as_of"],"last_ledger_id":last["ledger_id"],
                             "event_upper_seq":last["event_upper_seq"],"original_04_valuation_at":report["valuation_as_of"] if report else None,
                             "match_requested_close":False})
    default_db=PORTAL/"local/policies.sqlite3"
    assert not default_db.is_file(), "Canonical default store changed, inspect scoped runtime and update this evidence"
    stdout,_=child("canonical_03_default_store_read", [sys.executable,"-B","-m","domains.user_config.replay",
                    "--policy-db",str(default_db),"read","--run-id",actual_known[0]["run_id"]],cwd=PORTAL,expected=2)
    native_03=json.loads(stdout)
    assert native_03["reason"]=="CANONICAL_POLICY_DATABASE_REQUIRED"

    native,native_pins=mirror_worker(output)
    shutil.copyfile(EXEC/"close_schedule.py",native/"close_schedule.py")
    bad=native/"current_session_rejected"
    _,err=child("original_close_host_dec7_denial",[sys.executable,"-B",str(native/"close_host.py"),
                  "run-once","--state",str(bad),"--through",DUE],expected=1)
    original_denial=json.loads(err)
    assert original_denial["error"]=="ONLY_VERIFIED_HISTORICAL_CUTOFF_ALLOWED"
    assert not any((bad/p).exists() for p in ("worker_state","inbox.sqlite3"))
    historical=native/"historical_reopen"
    historical.mkdir()
    for name in ("host.sqlite3","inbox.sqlite3","worker_state/worker.sqlite3","worker_state/close.sqlite3","host.lock"):
        source=ORIGINAL_WMT/name
        pinned[str(source)]=digest(source)
        destination=historical/name
        destination.parent.mkdir(exist_ok=True)
        shutil.copyfile(source,destination)
    history_inputs={p:digest(p) for p in (historical/"host.sqlite3",historical/"inbox.sqlite3",
                                       historical/"worker_state/worker.sqlite3",historical/"worker_state/close.sqlite3")}
    stdout,_=child("original_2021_foreground_repeat_read_only",
        [sys.executable,"-B",str(native/"close_schedule.py"),"run","--state",str(historical),
         "--historical-start","2021-12-03T21:16:00Z","--through","2021-12-03T21:16:00Z","--rate","12"])
    rows=[json.loads(line) for line in stdout.splitlines()]
    assert rows[-1]["status"]=="plan_completed" and rows[-1]["completed"]==5
    assert not any(row["event"]=="native_host_started" for row in rows)
    assert all(digest(path)==h for path,h in history_inputs.items())
    assert sql(historical/"inbox.sqlite3","SELECT COUNT(*) FROM inbox")==[(33,)]

    @contextmanager
    def portal_server():
        arguments=[sys.executable,"-B",str(PORTAL/"serve.py"),"--port","0","--state-dir",str(output/"portal_state"),
                   "--research-close-source",str(OLD_MANIFEST),"--research-close-worker-db",
                   str(ORIGINAL_WMT/"worker_state/worker.sqlite3")]
        with subprocess.Popen(arguments,cwd=PORTAL,env=ENV,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as worker:
            try:
                assert select.select([worker.stdout],[],[],8)[0]
                line=worker.stdout.readline()
                yield int(line.split("127.0.0.1:")[1].split("/")[0])
            finally:
                worker.terminate()
                out,err=worker.communicate(timeout=8)
                (output/"original_portal.log").write_text(out+err)
                commands.append({"label":"original_portal","argv":arguments,"pid":worker.pid,
                                 "exit_code":worker.returncode,"intentional_stop":worker.returncode==-signal.SIGTERM})

    def read_route(port,path,**params):
        target=path+"?"+urlencode(params)
        try:
            resp=HTTP.open(f"http://127.0.0.1:{port}"+target,timeout=8)
        except HTTPError as error:
            resp=error
        with resp:
            body=resp.read()
            queries.append({"route":target,"status":resp.status,"response":json.loads(body)})
            return resp.status,json.loads(body)

    with portal_server() as port:
        live_04=read_route(port,"/api/research-close",period="day",strategy="combined",date=DAY,
                           reported_at=due["wall_observed_at"])
        assert live_04==(404,{"error":"CLOSE_PERIOD_NOT_COVERED"})
        code,ongoing=read_route(port,"/api/research-close-worker",reported_at=due["wall_observed_at"])
        assert code==200 and ongoing["completed"]==5 and ongoing["worker"]["live_vendor_arrived_at_utc"] is None
        code,june=read_route(port,"/api/research-close",period="week",strategy="combined",date="2021-06-07",
                             reported_at=due["wall_observed_at"])
        assert code==200 and june["metrics"]["closing_nav"]=="2045.57"
    pins={**pinned,**native_pins}
    assert all(digest(Path(p))==h for p,h in pins.items())
    sources=price_sources()
    write(output/"verification.json",{"status":"PASS_PRECONDITIONS_ONLY","commands":commands,"http":queries,
        "wall_before_real_session":before,"wall_due_no_current_bindings":due,"late_control":late,
        "current_actual_late_receipt_confirmed":False,"current_03_historical_controls":actual_known,
        "dec7_current_03_native_default_store_denial":native_03,"dec7_current_host_denial":original_denial,
        "dec7_current_04_portal_denial":live_04[1],"prices":sources,
        "new_financial_reports":0,"new_notice_receipts":0,"known_2021_unchanged_paths":{str(p):h for p,h in history_inputs.items()},
        "read_only_source_sha256_before_after":pins})


if __name__=="__main__":
    out=Path(sys.argv[1]).resolve()
    assert out.parent==HERE
    verify(out)
