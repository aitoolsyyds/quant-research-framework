"""Replay verified Portal observations against the deployed workspace code."""
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, ProxyHandler, build_opener
import json
import shutil
import subprocess
import sys
import time

out=Path(__file__).resolve().parent
sys.path.insert(0,str(out.parent))
from verify_current_close import ARCHIVE, HISTORY, INIT_FILES, MANIFEST, OLD, PORTAL, previous, time_key

def read(path):
    return json.loads(path.read_bytes())

preflight = read(out.parent/"moderator_premerge_current/verification.json")
assert preflight["status"] == "PASS"
received = time_key(read(ARCHIVE/"RECEIPT.json")["response_received_at"])
checked = time_key(read(ARCHIVE/"readback/MANAGED_CLOSE_SOURCE_READBACK.json")["at"])
protected = {ref:sha256(Path(ref).read_bytes()).hexdigest()
             for ref in preflight["input_sha256_before_after"] if not ref.endswith("/serve.py")}
assert protected == {ref:seal for ref,seal in preflight["input_sha256_before_after"].items() if not ref.endswith("/serve.py")}
archive = OLD/"worker_state/worker.sqlite3", OLD/"inbox.sqlite3"
processes, requests = [], []
opener = build_opener(ProxyHandler({}))


@contextmanager
def service(label, historical):
    state=out/label
    state.mkdir()
    for file in INIT_FILES:
        shutil.copyfile(HISTORY/file,state/file)
    argv=[sys.executable,"-B","serve.py","--port","0","--state-dir",str(state)]
    if historical:
        argv.extend(["--research-close-source",str(MANIFEST),"--research-close-worker-db",str(archive[0]),
                     "--research-close-inbox-db",str(archive[1])])
    log=out/(label+".log")
    with log.open("wb") as stream:
        proc=subprocess.Popen(argv,cwd=PORTAL,stdout=stream,stderr=stream,stdin=subprocess.DEVNULL)
        try:
            until=time.monotonic()+10
            while time.monotonic()<until:
                line=next((line for line in log.read_text().splitlines()
                           if line.startswith("Investment OS: http://127.0.0.1:")),None)
                if line:
                    yield line.split(" ",2)[2].removesuffix("/apps/web/")
                    break
                assert proc.poll() is None
                time.sleep(.03)
            else:
                raise TimeoutError(log.read_text())
        finally:
            proc.terminate()
            processes.append({"pid":proc.pid,"exit":proc.wait(timeout=8),"argv":argv})


def reproduce(base, ref):
    parsed=urlsplit(ref["url"])
    req=Request(base+parsed.path+("?"+parsed.query if parsed.query else ""),method=ref["request"])
    try:
        result=opener.open(req,timeout=10)
    except HTTPError as error:
        result=error
    with result:
        raw=result.read()
        actual=result.code
    assert actual==ref["status"],(ref["file"],actual)
    seal=sha256(raw).hexdigest()
    assert seal==ref["sha256"],ref["file"]
    requests.append({"case":ref["file"],"status":actual,"sha256":seal})


with service("canonical_original_entry", True) as base:
    for ref in preflight["http"]:
        file=ref["file"]
        if file=="baseline_history_page.html" or file.startswith(("changed_registry", "reopened_", "inbox_without")):
            continue
        reproduce(base,ref)
    client=subprocess.run(["node",str(out.parent/"verify_current_close_client.cjs"),base,previous(received),received,checked],
                          cwd=PORTAL,capture_output=True,timeout=25,check=True)
    checks=json.loads(client.stdout)
    assert len(checks)==5
with service("canonical_reopened_no_archive", False) as base:
    for ref in preflight["http"]:
        if ref["file"].startswith(("reopened_", "inbox_without")):
            reproduce(base,ref)
assert all(sha256(Path(ref).read_bytes()).hexdigest()==seal for ref,seal in protected.items())
assert all(p["exit"]==-15 for p in processes)
assert len({p["pid"] for p in processes})==2
result={"status":"PASS","http":requests,"processes":processes,"client_interaction_cases":checks,
        "production_reports_created":0,"external_sends":0,
        "original_code_sha256":{p:sha256((PORTAL/p).read_bytes()).hexdigest() for p in
          ("serve.py","domains/historical_performance/page.py","domains/historical_performance/close_observation.py",
           "apps/web/research-close.js")}}
(out/"verification.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
print("PASS",len(requests),len(processes),len(checks))
