"""Run the historical 05→03→04→Portal control without inventing current receipts."""
from contextlib import contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
import json,os
from pathlib import Path
import select,shutil,signal,subprocess,sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import build_opener,ProxyHandler

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[4]
PROJECT_PATH=Path("05_数据与运行支撑/Investment_OS_2.0")
PORTAL=HERE/"portal_mirror"/PROJECT_PATH
SOURCE=HERE.parents[2]/"V1.2中控联调/portal_canonical_acceptance/admitted_history_readback_v2/state"
MANIFEST=HERE.parents[1]/"execution/wave9/source_manifest.json"
EXEC=HERE.parents[1]/"execution/wave15"
REG=PORTAL/"domains/historical_performance/managed_close_sources.json"
ENV={**os.environ,"PYTHONDONTWRITEBYTECODE":"1"}
HTTP=build_opener(ProxyHandler({}))
CASE="mom12m-june11"

def read(path):return json.loads(path.read_bytes())
def digest(path):return sha256(path.read_bytes()).hexdigest()
def write(path,data):path.write_text(json.dumps(data,ensure_ascii=False,indent=2)+"\n")

def run(out):
    out.mkdir()
    state=out/"state"; state.mkdir()
    pins={str(path):digest(path) for path in (SOURCE/"policies.sqlite3",SOURCE/"admitted_history.sqlite3",MANIFEST,EXEC/"close_host.py")}
    for name in ("policies.sqlite3","admitted_history.sqlite3"):
        shutil.copyfile(SOURCE/name,state/name)
    original_policy=digest(state/"policies.sqlite3")
    commands,requests=[],[]
    entry=read(REG)["historical_controls"][CASE]
    run_id=entry["run_id"]
    day=entry["session_date"]
    def command(label,args,expected=0):
        with subprocess.Popen(args,cwd=PORTAL,env=ENV,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as proc:
            stdout,stderr=proc.communicate(timeout=28)
            commands.append({"label":label,"argv":args,"native_pid":proc.pid,"exit_code":proc.returncode})
        (out/(label+".stdout")).write_text(stdout)
        (out/(label+".stderr")).write_text(stderr)
        assert proc.returncode==expected,(label,stdout,stderr)
        return stdout,stderr
    def pub(label,source,date,*,run=run_id,history=False,expected=0):
        cmd=[sys.executable,"-B","-m","domains.historical_performance.managed_close","--state-dir",str(state),
             "--source",source,"--run-id",run,"--session",date]
        if history:
            cmd.append("--historical-control")
        return json.loads(command(label,cmd,expected)[0])
    @contextmanager
    def portal(label,root=PORTAL):
        cmd=[sys.executable,"-B",str(root/"serve.py"),"--port","0","--state-dir",str(state),
             "--research-close-source",str(MANIFEST)]
        with subprocess.Popen(cmd,cwd=root,env=ENV,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as proc:
            line=""
            try:
                assert select.select([proc.stdout],[],[],8)[0],label
                line=proc.stdout.readline()
                yield int(line.split("127.0.0.1:")[1].split("/")[0])
            finally:
                proc.terminate()
                stdout,stderr=proc.communicate(timeout=8)
                (out/(label+".log")).write_text(line+stdout+stderr)
                commands.append({"label":label,"argv":cmd,"native_pid":proc.pid,"exit_code":proc.returncode,
                                 "intentional_stop":proc.returncode==-signal.SIGTERM})

    def fetch(port,path="/api/research-close",**params):
        target=path+("?" + urlencode(params) if params else "")
        try:
            answer=HTTP.open(f"http://127.0.0.1:{port}"+target,timeout=9)
        except HTTPError as error:
            answer=error
        with answer:
            raw=answer.read()
            requests.append({"target":target,"http":answer.status,"sha256":sha256(raw).hexdigest()})
            return answer.status,json.loads(raw) if answer.headers.get_content_type()=="application/json" else raw.decode()

    stable_before=digest(state/"admitted_history.sqlite3")
    for label, source, date, checked_run, flag, code in (
        ("current_dec7_denies_missing","current-dec7","2026-12-07",run_id,False,"MANAGED_CLOSE_SOURCE_NOT_REGISTERED"),
        ("current_refuses_archive",CASE,day,run_id,False,"MANAGED_CLOSE_SOURCE_NOT_REGISTERED"),
        ("same_source_wrong_session",CASE,"2021-06-10",run_id,True,"MANAGED_CLOSE_SOURCE_SESSION_OR_RUN_MISMATCH"),
        ("same_source_wrong_run",CASE,day,"0"*64,True,"MANAGED_CLOSE_SOURCE_SESSION_OR_RUN_MISMATCH"),
    ):
        reply=pub(label,source,date,run=checked_run,history=flag,expected=2)
        assert reply["reason"]==code
    assert digest(state/"admitted_history.sqlite3")==stable_before

    native_checks="""import copy,json,sys
from pathlib import Path
from domains.historical_performance import managed_close as m
entry=m.catalog()['historical_controls']['mom12m-june11']
calendar={'2021-06-10':'2021-06-10T20:00:00Z','2021-06-11':'2021-06-11T20:00:00Z'}
out={}
bad=copy.deepcopy(entry)
bad['points'][-1]['observed_at']='2021-06-11T20:10:00Z'
bad['observed_at']='2021-06-11T20:10:00Z'
early=copy.deepcopy(entry)
early['received_at']='2021-06-11T19:59:59Z'
tests=[('after_hours_mark',lambda:m.validate_quote_clocks(bad,calendar),'MANAGED_CLOSE_MARK_NOT_AT_OFFICIAL_CLOSE'),
       ('received_before_mark',lambda:m.validate_quote_clocks(early,calendar),'MANAGED_CLOSE_RECEIPT_BEFORE_QUOTE'),
       ('missing_native_03_close',lambda:m.current_events(Path(sys.argv[1]),entry['run_id'],entry),
        'MANAGED_CLOSE_03_NATIVE_CLOSE_RECEIPT_REQUIRED')]
for label,operation,reason in tests:
    try:operation()
    except ValueError as error:
        assert str(error)==reason,error
        out[label]=str(error)
    else:raise AssertionError(label)
print(json.dumps(out))
"""
    denials=json.loads(command("negative_boundary_checks",[sys.executable,"-B","-c",native_checks,str(state/"policies.sqlite3")])[0])
    origin=json.loads(command("read_only_03_compatibility_export",
        [sys.executable,"-B","-m","domains.historical_performance.managed_close","--state-dir",str(state),
         "--source",CASE,"--run-id",run_id,"--session",day,"--historical-control","--export-03"])[0])
    assert digest(state/"admitted_history.sqlite3")==stable_before
    assert digest(state/"policies.sqlite3")==original_policy
    assert origin["native_close_receipt"] is None and origin["points"][-1]["snapshot"]["event_upper_seq"]==3
    assert origin["points"][-1]["snapshot"]["kind"]=="rebalance"
    published=pub("original_managed_control_publish",CASE,day,history=True)
    at=published["registered_at"]
    before=(datetime.fromisoformat(at)-timedelta(microseconds=1)).isoformat()
    assert published["report"]["closing_nav"]=="889.40" and published["report"]["opening_nav"]=="882.70"
    assert published["native_close_receipt"] is None and published["scope"]=="isolated_historical_control"
    assert published["ledger_snapshot_id"]==published["report"]["source_ledger_id"] and published["event_upper_seq"]==3
    assert published["report"]["first_input_complete_at"]==max(published["receipt_at"],"2026-12-07T16:31:54.945800Z")
    assert at>published["report"]["first_input_complete_at"]>published["observed_at"]
    assert len(published["positions"])==10 and published["fees_to_date"]=="1.46"
    assert digest(state/"policies.sqlite3")==original_policy
    stable=digest(state/"admitted_history.sqlite3")
    assert pub("exact_retry_preserves_first_registration",CASE,day,history=True)==published
    assert digest(state/"admitted_history.sqlite3")==stable
    source={}
    old_args={"strategy":"combined","period":"week","date":"2021-06-07","reported_at":"2026-12-07T17:00:00Z"}
    port_original=ROOT/PROJECT_PATH
    with portal("original_unmodified",port_original) as port:
        native_status,native_june=fetch(port,**old_args)
        assert native_status==200 and native_june["metrics"]["closing_nav"]=="2045.57"
    args={"strategy":"mom12m","period":"day","date":day,"managed_run":run_id}
    for i in range(2):
        with portal(f"managed_portal_reopen_{i}") as port:
            assert fetch(port,**old_args)==(200,native_june)
            code, earlier=fetch(port,**args,reported_at=before)
            assert code==200 and earlier["status"]=="not_yet_reported" and earlier["metrics"] is None
            code, ready=fetch(port,**args,reported_at=at)
            assert code==200 and ready["managed_close"]==published and ready["metrics"]["closing_nav"]=="889.40"
            assert fetch(port,**{**args,"date":"2026-12-07"},reported_at=at)==(404,{"error":"MANAGED_CLOSE_NOT_REGISTERED"})
            assert fetch(port,**{**args,"strategy":"combined"},reported_at=at)[0]==404
            ui=fetch(port,"/apps/web/research-history",strategy="mom12m")
            assert ui[0]==200 and 'name="managed_run"' in ui[1] and 'for="close-managed-run"' in ui[1]
            result={"before":earlier,"first":ready}
            if i:
                assert result==source
            source=result
    assert digest(state/"admitted_history.sqlite3")==stable and digest(state/"policies.sqlite3")==original_policy
    assert all(digest(Path(path))==h for path,h in pins.items())
    write(out/"verification.json",{"status":"PASS_ISOLATED_HISTORICAL_CONTROL","commands":commands,"requests":requests,
          "source_sha256_before_after":pins,"input_boundary_refusals":denials,"publication":published,
          "portal_before_and_at":source,"read_only_03_export":origin,"original_june_payload_unchanged":True,"inbox_or_external_sends":0})

if __name__=="__main__":
    out=Path(sys.argv[1]).resolve()
    assert out.parent==HERE
    run(out)
