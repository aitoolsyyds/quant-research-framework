"""Exercise persistent AMTX supplemental registration through original CLI and HTTP."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import file_digest, sha256
import json
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from run_candidate import HERE, PORTAL, PROJECT


PARENT_STATE = HERE.parent/"wave17/moderator_canonical/state"
BUNDLE = HERE/"amtx_final_membership_registration.json"
RUNNER = HERE/"run_candidate.py"
DB = "feedback_receipts.sqlite3"
API = "/api/admitted-research-history/research-annotations"
ANNOTATION = "01_research_annotation"
NEW_RECEIPT = "b671fb5cad9c01ec05c9a0e0c995fd2d8aefe3ba043d6e5e9d69faa30a72f7ff"


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream,"sha256").hexdigest()


def z(time):
    return time.isoformat().replace("+00:00","Z")


def stamp(time):
    return datetime.fromisoformat(time)


def records(state):
    path = state/DB
    if not path.is_file():
        return []
    with sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1",uri=True) as db:
        assert db.execute("PRAGMA quick_check").fetchone() == ("ok",)
        if not db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='portal_records'").fetchone():
            return []
        return db.execute("SELECT kind,id,owner,body,digest FROM portal_records ORDER BY kind,id").fetchall()


def get(port, **query):
    url = f"http://127.0.0.1:{port}{API}?" + urlencode(query)
    try:
        response = urlopen(url, timeout=4)
    except HTTPError as error:
        response = error
    with response:
        return response.status, json.load(response)


@contextmanager
def server(state, log, *, native):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        port = sock.getsockname()[1]
    entry = [str(PORTAL/"serve.py")] if native else [str(RUNNER),"serve"]
    argv = [sys.executable,"-B",*entry,"--state-dir",str(state),"--port",str(port)]
    with log.open("w") as stream:
        proc = subprocess.Popen(argv,cwd=PORTAL,stdout=stream,stderr=subprocess.STDOUT)
        try:
            end = monotonic()+12
            while monotonic()<end and proc.poll() is None:
                try:
                    get(port)
                except (URLError,ConnectionError,TimeoutError):
                    sleep(0.1)
                else:
                    break
            else:
                raise AssertionError(f"Portal failed to start: {log.read_text()}")
            yield port, argv
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def verify(output):
    case = read(BUNDLE)
    parent = case["parent"]
    old_id = parent["receipt_id"]
    root_target = parent["original_02_target_id"]
    exact_input = [BUNDLE, PARENT_STATE/DB, PORTAL/"serve.py",
                   *(PORTAL/"domains/historical_performance"/name for name in
                     ("feedback.py","research_registration.py","admitted_routes.py")),
                   *(PROJECT/case[key]["path"] for key in
                     ("pdf","archive_headers","capture_receipt","wave26_verified_supplement"))]
    inputs = {str(path):sha(path) for path in exact_input}
    deployed = [(PORTAL/"domains/historical_performance"/name).read_bytes()==(HERE/"candidate"/name).read_bytes()
                for name in ("research_registration.py","feedback.py")]
    assert all(deployed) or not any(deployed),"Candidate partially present in canonical source"
    canonical = all(deployed)
    state = output/"state"
    state.mkdir()
    for file in PARENT_STATE.glob("*.sqlite3"):
        shutil.copyfile(file,state/file.name)
    originals = records(state)
    assert len(originals) == 8 and sum(r[0]=="feedback_receipt" for r in originals)==6
    old = json.loads(next(r[3] for r in originals if r[1]==old_id))
    old_sha = sha(state/DB)
    fresh = output/"requires_parent"
    fresh.mkdir()
    commands = []
    http_calls = []

    def cli(label, input_args, *, local=state, legacy=False, reason=None):
        command = [sys.executable,"-B"]
        command.extend(("-m","domains.historical_performance.feedback") if legacy or canonical else (str(RUNNER),"feedback"))
        command.extend(("--state-dir",str(local),*input_args))
        proc = subprocess.run(command,cwd=PORTAL,text=True,capture_output=True,timeout=40)
        expected = 2 if reason else 0
        assert proc.returncode==expected,(label,proc.returncode,proc.stdout,proc.stderr)
        row = json.loads(proc.stdout)
        if reason:
            assert row["reason"]==reason,(label,row)
        return {"label":label,"argv":command,"cwd":str(PORTAL),"exit_code":proc.returncode,"stdout":row,"stderr":proc.stderr}

    def run(label, *args, **kwargs):
        result = cli(label,args,**kwargs)
        commands.append(result)
        return result["stdout"]

    def http(label, port, status, **query):
        actual, body = get(port,**query)
        assert actual==status,(label,actual,body)
        http_calls.append({"label":label,"port":port,"status":actual,"query":query,"body":body})
        return body

    def request(card=case["card"]["card_id"],target=root_target,case_id=case["case_id"]):
        return ("receive-research","--case-id",case_id,"--card-id",card,"--target-id",target)

    def lookup(receipt, as_of):
        return ("read-research","--receipt-id",receipt,"--as-of",as_of)

    no_receipt = "RESEARCH_RECEIPT_NOT_VISIBLE"
    if canonical:
        run("canonical_supplement_absent_at_historical_cutoff",
            *lookup(NEW_RECEIPT,"2021-06-30T20:00:01Z"),legacy=True,reason=no_receipt)
    else:
        run("canonical_not_registered",*request(),legacy=True,reason="RESEARCH_CASE_UNKNOWN")
    run("candidate_requires_persisted_parent",*request(),local=fresh,reason="RESEARCH_SUPPLEMENT_PARENT_NOT_RECEIVED")
    assert records(fresh)==[]
    run("candidate_rejects_parent_card_as_child",*request(card=parent["card_id"]),reason="RESEARCH_CARD_BINDING_MISMATCH")
    run("candidate_rejects_wrong_original_target",*request(target="0"*64),reason="RESEARCH_SUPPLEMENT_PARENT_BINDING_MISMATCH")
    assert run("old_receipt_unchanged_before_registration",*lookup(old_id,old["received_at"]))==old
    as_of = z(datetime.now(timezone.utc))
    run("new_not_visible_before_registration",*lookup(NEW_RECEIPT,as_of),reason=no_receipt)
    assert records(state)==originals and sha(state/DB)==old_sha
    servers = []
    with server(state,output/"first_portal.log",native=canonical) as (port,argv):
        servers.append(argv)
        base = http("list_before_registration",port,200,as_of=as_of)["items"]
        assert len(base)==2 and old in base
        assert http("single_before_registration",port,404,as_of=as_of,receipt_id=NEW_RECEIPT)["error"]==no_receipt
        start = datetime.now(timezone.utc)
        with ThreadPoolExecutor(max_workers=2) as worker:
            concurrent = list(worker.map(lambda index:cli(f"concurrent_receive_{index}",request()),(1,2)))
        commands.extend(concurrent)
        accepted = concurrent[0]["stdout"]
        assert accepted==concurrent[1]["stdout"] and accepted["receipt_id"]==NEW_RECEIPT
        received = stamp(accepted["received_at"])
        assert start <= received <= datetime.now(timezone.utc)
        assert stamp(accepted["supplement_prepared_at"]) < received
        at, before = accepted["received_at"], z(received-timedelta(microseconds=1))
        assert http("new_just_before_commit",port,404,as_of=before,receipt_id=NEW_RECEIPT)["error"]==no_receipt
        assert http("new_at_commit",port,200,as_of=at,receipt_id=NEW_RECEIPT)["items"]==[accepted]
        assert http("old_still_visible",port,200,as_of=at,receipt_id=old_id)["items"]==[old]
        assert http("historical_cutoff_new",port,404,as_of="2021-06-30T20:00:01Z",
                    receipt_id=NEW_RECEIPT)["error"]==no_receipt
        assert http("future_cutoff",port,400,as_of="2099-01-01T00:00:00Z")["error"]=="RESEARCH_RECEIPT_CUTOFF_IN_FUTURE"
        assert http("list_after_commit",port,200,as_of=at)["items"] != base
    with server(state,output/"reopened_portal.log",native=canonical) as (port,argv):
        servers.append(argv)
        assert http("reopened_cutoff_exact",port,200,as_of=at,receipt_id=NEW_RECEIPT)["items"]==[accepted]
        assert http("reopened_cutoff_microsecond_before",port,404,as_of=before,
                    receipt_id=NEW_RECEIPT)["error"]==no_receipt
        assert len(http("reopened_list",port,200,as_of=at)["items"])==3
    committed_sha = sha(state/DB)
    run("cli_before_first_receive",*lookup(NEW_RECEIPT,before),reason=no_receipt)
    assert run("cli_exact_first_receive",*lookup(NEW_RECEIPT,at))==accepted
    assert run("retry_keeps_first_receive",*request())==accepted and sha(state/DB)==committed_sha
    assert run("old_cli_exact_original_time",*lookup(old_id,old["received_at"]))==old
    assert set(accepted["analysis_eligibility"]["reasons"]) == set(old["analysis_eligibility"]["reasons"])-{"MISSING_FINAL_ISSUER_INDEX_EVENT"}
    assert accepted["analysis_eligibility"]["status"]=="NO_ANALYSIS_TARGET"
    assert accepted["analysis_target"] is accepted["order_target"] is accepted["historical_project_ingestion_at"] is None
    assert accepted["order_authorization"] is False and accepted["original_02_target_id"]==old["original_02_target_id"]
    assert accepted["final_index_evidence"]["external_archive_at"]=="2021-06-25T22:30:12Z"
    assert accepted["final_index_evidence"]["historical_project_received_at"] is None
    assert accepted["final_index_evidence"]["attributable_flow"] is None
    assert accepted["public_evidence_status"]["final_issuer_index_membership_at_cutoff"] is True
    stored = records(state)
    assert len(stored)==len(originals)+1 and [r for r in stored if r[1]!=NEW_RECEIPT]==originals

    for label in ("missing_parent","resealed_scope","resealed_before_preparation"):
        test = output/label
        test.mkdir()
        shutil.copyfile(state/DB,test/DB)
        with sqlite3.connect(test/DB) as db:
            if label=="missing_parent":
                db.execute("DELETE FROM portal_records WHERE kind=? and id=?",(ANNOTATION,old_id))
            else:
                row = dict(accepted)
                if label=="resealed_scope":
                    row["public_evidence_status"]={**row["public_evidence_status"],"passive_share_demand_at_cutoff":1}
                else:
                    row["received_at"]=accepted["source_archived_at"]
                raw = json.dumps(row, sort_keys=True, separators=(",",":"), allow_nan=False)
                db.execute("UPDATE portal_records SET body=?,digest=? WHERE kind=? AND id=?",
                           (raw,sha256(raw.encode()).hexdigest(),ANNOTATION,NEW_RECEIPT))
        run(label,*lookup(NEW_RECEIPT,at),local=test,
            reason="RESEARCH_SUPPLEMENT_PARENT_NOT_RECEIVED" if label=="missing_parent" else "RESEARCH_RECEIPT_BINDING_INVALID")
        if label!="missing_parent":
            assert run(label+"_old_still_valid",*lookup(old_id,at),local=test)==old

    bundle_probe = """
from hashlib import sha256
from pathlib import Path
import sys
sys.path.insert(0, sys.argv.pop(1))
from run_candidate import load_candidate
load_candidate()
from domains.historical_performance import feedback, research_registration as registration
path = Path(sys.argv.pop(1))
case_id = registration.AMTX_FINAL_CASE_ID
registration.CASE_BINDINGS[case_id] = (str(path.relative_to(registration.admitted.PROJECT)),
                                       sha256(path.read_bytes()).hexdigest(),
                                       registration.CASE_BINDINGS[case_id][2])
feedback.main()
"""
    dodgy_pdf = output/"changed_source.pdf"
    dodgy_pdf.write_bytes((PROJECT/case["pdf"]["path"]).read_bytes()+b"\n")
    variants = (
        ("altered_pdf", {**case,"pdf":{**case["pdf"],"path":str(dodgy_pdf.relative_to(PROJECT))}},
         "RESEARCH_ARTIFACT_HASH_MISMATCH"),
        ("forged_project_archive_at_2021",
         {**case,"expected_final_membership":{**case["expected_final_membership"],
                                              "project_archived_at":"2021-06-25T22:30:12Z"}},
         "RESEARCH_SUPPLEMENT_SOURCE_CLOCK_MISMATCH"),
    )
    for label, body, reason in variants:
        path = output/(label+".json")
        path.write_text(json.dumps(body))
        argv = [sys.executable,"-B","-c",bundle_probe,str(HERE),str(path),"--state-dir",str(state),*request()]
        result = subprocess.run(argv,cwd=PORTAL,text=True,capture_output=True,timeout=40)
        assert result.returncode==2 and json.loads(result.stdout)["reason"]==reason,(label,result.stdout,result.stderr)
        commands.append({"label":label,"argv":argv,"cwd":str(PORTAL),"exit_code":result.returncode,
                         "stdout":json.loads(result.stdout),"stderr":result.stderr})

    selection = HERE.parents[1]/"selection/selection.py"
    argv = [sys.executable,"-B",str(selection),"--judgment-card",str(BUNDLE),"--admission-id",case["case_id"]]
    result = subprocess.run(argv,cwd=PROJECT,text=True,capture_output=True,timeout=40)
    assert result.returncode==2 and json.loads(result.stdout)["reason"]=="ANNOTATION_OR_UNQUALIFIED_CARD"
    commands.append({"label":"original_analysis_gate_rejects_supplement","argv":argv,"cwd":str(PROJECT),
                     "exit_code":result.returncode,"stdout":json.loads(result.stdout),"stderr":result.stderr})
    assert sha(state/DB)==committed_sha
    changed = [path for path,digest in inputs.items() if sha(Path(path))!=digest]
    assert not changed,("Protected inputs changed during the run",changed)
    (output/"receipt.json").write_text(json.dumps(accepted,ensure_ascii=False,indent=2)+"\n")
    (output/"verification.json").write_text(json.dumps({
        "commands":commands,"server_start_commands":servers,"http_checks":http_calls,"protected_inputs":inputs,
        "old_annotations_preserved":2,"old_feedback_preserved":6,"new_appended_annotations":1,
        "trusted_database_sha256":committed_sha,"original_receipt":old,
        "new_receipt":accepted,"source_mode":"canonical" if canonical else "isolated_candidate",
        "shared_state_new_receipts":0,"analysis_targets":0,"orders":0,
    },ensure_ascii=False,indent=2)+"\n")
    print(f"Verified {len(commands)} original CLI runs, {len(http_calls)} HTTP reads and one SQLite supplement")


if __name__ == "__main__":
    leaf, = sys.argv[1:]
    assert leaf not in {"",".",".."} and Path(leaf).name==leaf
    out = HERE/leaf
    out.mkdir()
    verify(out)
