"""Verify the second approved merger set in the original Portal and preserve old previews."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler
import json
import shutil
import sqlite3
import subprocess
import sys
import time

here = Path(__file__).resolve().parent
lanes = here.parents[1]
root = lanes.parents[2]
portal = root / "05_数据与运行支撑/Investment_OS_2.0"
source = lanes / "execution/wave26/accepted"
review = lanes / "execution/wave26/moderator_canonical/canonical"
legacy = here.parent / "wave27/moderator_canonical_1625/state/asset_research_preview.sqlite3"
assets = portal / "domains/historical_performance/asset_research.py"
state = here / datetime.now(timezone.utc).strftime("state_%H%M%S%f")
state.mkdir()
database = state / legacy.name
shutil.copyfile(legacy, database)
proofs = json.loads((review/"verification.json").read_text())["additional_cases"]
calls, requests, processes = [], [], []


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


protected = {path: digest(path) for path in (legacy, review/"ledger.sqlite3", review/"verification.json",
                                            source/"verification.json", assets)}


def stored(path):
    with sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1",uri=True) as db:
        assert db.execute("PRAGMA quick_check").fetchone()==("ok",)
        return dict(db.execute("SELECT id,body FROM portal_records WHERE kind='sealed_asset_research_preview'"))


def cli(operation, key, expect=0):
    args = [sys.executable,"-B","-m","domains.historical_performance.asset_research",
            "--state-dir",str(state),operation,"--case",key]
    p = subprocess.run(args,cwd=portal,capture_output=True,timeout=20)
    assert p.returncode==expect,(key,p.stderr,p.stdout[:400])
    calls.append({"case":key,"action":operation,"exit":p.returncode,"stdout_sha256":sha256(p.stdout).hexdigest()})
    return json.loads(p.stdout)


@contextmanager
def server(index):
    log = here/f"server-{index}.log"
    argv = [sys.executable,"-B","serve.py","--port","0","--state-dir",str(state),"--asset-research-preview"]
    with log.open("wb") as sink:
        p = subprocess.Popen(argv,cwd=portal,stdout=sink,stderr=sink,stdin=subprocess.DEVNULL)
        try:
            end = time.monotonic() + 12
            while time.monotonic()<end:
                line = next((line for line in log.read_text().splitlines() if line.startswith("Investment OS: ")),None)
                if line:
                    base = line.split(" ",2)[2].removesuffix("/apps/web/")
                    break
                assert p.poll() is None
                time.sleep(0.03)
            else:
                raise TimeoutError(log.read_text())
            yield base
        finally:
            p.terminate()
            processes.append({"pid":p.pid,"exit":p.wait(timeout=8)})


connection = build_opener(ProxyHandler({}))
def get(base, route, *, status=200, **query):
    url = base+route+"?"+urlencode(query)
    try:
        with connection.open(url,timeout=8) as response:
            actual, body = response.status, response.read()
    except HTTPError as err:
        actual, body = err.code, err.read()
    assert actual==status,(url,actual,body[:500])
    requests.append({"route":route,"query":query,"status":actual,"sha256":sha256(body).hexdigest()})
    return json.loads(body) if route.startswith("/api/") else body.decode()


before = stored(database)
assert len(before)==10
added = {}
for proof in proofs:
    ticker=proof["ticker"]
    key="cash-merger-"+ticker.lower()
    report=json.loads((source/ticker/"04_report.json").read_text())
    result=cli("publish-preview",key)
    assert result["data"]["report"]==report and report["report_id"]==proof["report"]
    assert result["data"]["evidence"]["source_run_id"]==proof["run"]
    assert result["data"]["evidence"]["source_ledger_id"]==report["source_ledger_id"]
    assert result["data"]["cash_merger"]["broker_cash_available_at"] is None
    assert result["data"]["cash_merger"]["actual_project_intake_at"] is None
    assert report["benchmarks"]["eligible_universe_equal_weight"]["status"]=="missing"
    assert datetime.fromisoformat(result["available_at"])>=datetime.fromisoformat(json.loads((review/"verification.json").read_text())["checked_at"])
    added[key]=result
assert len(added)==9
sealed = digest(database)
for key, expected in added.items():
    assert cli("publish-preview",key)==expected and digest(database)==sealed
assert cli("publish-preview","cash-merger-unregistered",2)["reason"]=="ASSET_RESEARCH_SOURCE_NOT_ALLOWLISTED"
api="/api/asset-research-preview"
page="/apps/web/asset-research-preview"
for index in range(3):
    with server(index) as base:
        for key, expected in added.items():
            instant=expected["available_at"]
            if index==0:
                just_before=(datetime.fromisoformat(instant)-timedelta(microseconds=1)).isoformat().replace("+00:00","Z")
                assert get(base,api,case=key,decision_at=just_before)["status"]=="not_yet_available"
                assert 'id="asset-cash-merger"' not in get(base,page,case=key,decision_at=just_before)
                html=get(base,page,case=key,decision_at=instant)
                for value in ("按合约计算的应收","当时实际券商到账","全股票池正式基准",
                              expected["data"]["report"]["report_id"],expected["data"]["cash_merger"]["ticker"]):
                    assert value in html
                assert all("case="+other in html for other in added)
            seen=get(base,api,case=key,decision_at=instant)
            assert seen=={"status":"available","decision_at":instant,**expected}
        if index==2:
            for key, body in before.items():
                expected=json.loads(body)
                assert get(base,api,case=key,decision_at=expected["available_at"])["data"]==expected["data"]
        get(base,api,status=404,case="cash-merger-unregistered")
    assert digest(database)==sealed

rows=stored(database)
assert len(rows)==19 and {key:rows[key] for key in before}==before
assert all(digest(path)==seal for path, seal in protected.items())
assert len({p["pid"] for p in processes})==3 and all(p["exit"]==-15 for p in processes)
result={"status":"PASS","at":datetime.now(timezone.utc).isoformat(),"new_cases":list(added),"old_records_unchanged":len(before),
        "canonical_publish_cli":calls,"http":requests,"serve_processes":processes,
        "source_shas":{str(path):seal for path,seal in protected.items()},"outside_current_scope":True,
        "official_same_pool_labels_added":0,"broker_cash_confirmed":0}
(here/"readback.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
print("PASS",len(added),len(before),len(calls),len(requests))
