"""Bounded root readback and the existing monthly publisher after exact owner exits."""
from pathlib import Path
from datetime import datetime,timezone
import json,hashlib,sys,time,subprocess,os
HERE=Path(__file__).resolve().parent
BASE=HERE.parent;PIPE=BASE/'本地自动流水线_2026-12-03';HOME=PIPE/'month61_execution_E_v1'
sys.path.insert(0,str(PIPE/'scheduler_v2'))
from processes import process_identity

def pin(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def collect(year):
    scope=f'month61.14.{year}';folder=HOME/'native_state/attempts'/scope
    receipt=folder/'check-001/receipt.json';r=json.loads(receipt.read_bytes());node=json.loads((HOME/(scope+'.native_plan.json')).read_bytes())
    assert r['task_identity']==node['identity'] and r['status']=='passed' and r['complete'] is True
    counts=r['observed']['counts'];assert all(v['checked']==v['expected'] and v['differences']==0 for v in counts.values()) and counts['numeric']['checked']==1464
    for ref in r['observed']['pins']:
        p=Path(ref['path']);raw=p.read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
    evidence={'receipt':pin(receipt)}
    for phase in ['compute','check']:
        p=folder/f'{phase}-001/exit.json';v=json.loads(p.read_bytes());assert v['phase']==phase and v['attempt']==1 and v['reason'] is None and v['native_exit']==v['supervisor_exit']==0;evidence[phase]=pin(p)
    path=PIPE/f'controller_checks/month61_14_{year}_root_acceptance.json'
    if not path.exists():
        with path.open('x') as f:json.dump(dict(at_utc=datetime.now(timezone.utc).isoformat(),status=f'ACCEPTED_MONTH61_14_{year}_SCOPED',scope=scope,formal_keys=counts['structure']['checked'],samples=counts['numeric']['checked'],counts=counts,comparison=r['comparison'],native_exits=[0,0],formal_ledger_updated=False,evidence_sha256=evidence,receipt=str(receipt)),f,ensure_ascii=False,indent=2)
    else:
        old=json.loads(path.read_bytes());assert old['evidence_sha256']==evidence and old['counts']==counts
    return str(path)+'='+pin(path)

def main():
    snap=json.loads((HERE/'tech265_51block_continuation/snapshot.json').read_bytes());wait=snap['wait_for'];expected=tuple(wait['identity'])
    (HERE/'MONTH61_COLLECT_WAITING.json').write_text(json.dumps(dict(pid=os.getpid(),wait_for=wait,effects=False)))
    while True:
        actual=process_identity(wait['pid'])
        if actual is None:break
        assert actual==expected,'monthly PID identity changed';time.sleep(10)
    terminal=json.loads((HERE/'MONTH61_2018_2025_TERMINAL.json').read_bytes());assert terminal['passed']==8 and len(terminal['results'])==8
    refs=[collect(year) for year in range(2018,2026)]
    cmd=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B',str(PIPE/'validation/month61_annual_posting_v2/post.py')]
    reports={}
    for action in ['plan','post','plan']:
        r=subprocess.run(cmd+[action]+refs,capture_output=True,text=True,timeout=120)
        key='readback' if action=='plan' and 'plan' in reports else action
        reports[key]=dict(exit=r.returncode,stdout=r.stdout,stderr=r.stderr)
        (HERE/'MONTH61_COLLECT_REPORT.json').write_text(json.dumps(reports,ensure_ascii=False,indent=2));assert r.returncode==0
    assert json.loads(reports['readback']['stdout'])['eligible']==[]
    (HERE/'MONTH61_COLLECT_COMPLETE.json').write_text(json.dumps(dict(status='ROOT_READBACK_AND_EXISTING_PUBLISHER_COMPLETED',years=list(range(2018,2026)),pid=os.getpid(),effects=False),ensure_ascii=False,indent=2))

if __name__=='__main__':main()
