"""Only production launcher. Preparation/method receipt cannot open payloads."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,argparse,os,time,signal,gzip,csv,shutil
from datetime import datetime
from dataclasses import asdict
from support import HERE,D26,sha,load_module,GateError,N,atomic_json
from runtime import IO,Memory,Boundary,RecoveryHold

def scope_check(r,c):
    if r.get('status')!='CONTROLLER_AUTHORIZE_D27_BETA_V2_FULL_NAMESPACE_RUN':raise GateError('METHOD_ONLY_OR_PREPARATION_IS_NOT_REAL_READ_AUTHORITY')
    for k in ['source_id','project_version','purpose','scope','io_caps','limits','clock','recipe','source_manifest','monthly_manifest']:
        if r.get(k)!=c[k]:raise GateError('EXACT_SCOPE_MISMATCH:'+k)
    if r.get('contract_sha256')!=sha(HERE/'contract.json'):raise GateError('CONTRACT_SHA_MISMATCH')
    if not r.get('monthly_input_acceptance'):raise GateError('MONTHLY_INDEPENDENT_ACCEPTANCE_REQUIRED')

def gate(path,expected_sha,ready_sha):
    p=Path(path).resolve();controller=HERE.parents[2]/'中控/新中控接手_2026-12-01'
    if p.parent!=controller or sha(p)!=expected_sha:raise GateError('CONTROLLER_RECEIPT_PIN')
    r=json.loads(p.read_text());c=json.loads((HERE/'contract.json').read_text());scope_check(r,c)
    if r.get('CODE_READY_sha256')!=ready_sha:raise GateError('AUTHORITY_CODE_READY_BINDING_REQUIRED')
    if sha(HERE/'CODE_READY.json')!=ready_sha:raise GateError('CODE_READY_DRIFT')
    m=json.loads((HERE/'CODE_READY.json').read_text())['manifest']
    if r.get('code_manifest')!=m:raise GateError('AUTHORITY_CODE_MANIFEST_BINDING_REQUIRED')
    if sha(m['path'])!=m['sha256']:raise GateError('CODE_MANIFEST_DRIFT')
    for pin in json.loads(Path(m['path']).read_text())['files']+c['support_pins']+[c['source_manifest'],c['monthly_manifest'],r['monthly_input_acceptance']]:
        if Path(pin['path']).stat().st_size!=pin['bytes']or sha(pin['path'])!=pin['sha256']:raise GateError('PIN_DRIFT:'+pin['path'])
    accepted=json.loads(Path(r['monthly_input_acceptance']['path']).read_text())
    if r.get('monthly_acceptance_status')!=accepted.get('status')or not r.get('monthly_accepted_for_Beta_reuse'):raise GateError('MONTHLY_ACCEPTANCE_BINDING')
    old=json.loads(Path(c['v16_contract']).read_text());sys.path.insert(0,str(Path(old['stage5_reader']).parent));module=load_module('d27_original_stage5',old['stage5_reader']);reader=module.Stage5Reader();identity=reader.guard_identity();decisions=[]
    for sid,role,fields in old['original_qualifications']:
        if sid!=c['source_id']:continue
        d=reader.read_for_use(sid,role,purpose=c['purpose'],**identity,binding={'fields':fields},stage5_approval=old['stage5_approval'])
        if not d.allowed:raise GateError('ORIGINAL_STAGE5_ROLE_REJECT')
        decisions.append(asdict(d))
    if len(decisions)!=1:raise GateError('EXPECTED_ONE_BETA_ORIGINAL_ROLE')
    return c,{'original_Stage5':decisions,'authority_sha256':expected_sha,'native_domain_adoption':c['method_adoption'],'all_gates_before_payload_hash_or_decode':True,'cryptographic_signature':False}

def main():
    started=time.monotonic()
    ap=argparse.ArgumentParser();ap.add_argument('--receipt',required=True);ap.add_argument('--receipt-sha256',required=True);ap.add_argument('--code-ready-sha256',required=True);ap.add_argument('--run-id',required=True);ap.add_argument('--resume',action='store_true');a=ap.parse_args()
    if not a.run_id or any(x not in 'abcdefghijklmnopqrstuvwxyz0123456789_-'for x in a.run_id):raise ValueError('BAD_RUN_ID')
    # Bootstrap immutable small metadata only; account these explicit reads below.
    c=json.loads((HERE/'contract.json').read_text());sources=json.loads(Path(c['source_manifest']['path']).read_text());monthly=json.loads(Path(c['monthly_manifest']['path']).read_text());root=HERE/'runs'/a.run_id
    if root.exists()and not a.resume:raise RecoveryHold('EXISTING_RUN_EXPLICIT_RESUME_REQUIRED')
    root.mkdir(parents=True,exist_ok=True)
    identity={'receipt_sha256':a.receipt_sha256,'CODE_READY_sha256':a.code_ready_sha256,'contract_sha256':sha(HERE/'contract.json')};state=root/'checkpoint.json';restored=None
    if state.exists():
        snapshot=json.loads(state.read_text())
        if snapshot['identity']!=identity or snapshot['pending']:raise RecoveryHold('UNRECONCILED_INCOMPLETE_STAGE_NO_AUTO_REPLAY')
        restored=snapshot['used_upper_bound']
    io=IO(HERE.parents[3],root,[p['path']for p in sources['parts']],[p['path']for p in monthly['parts']]+[c['target_age_output']['path']],c['io_caps'],restored)
    for f in [HERE/'contract.json',HERE/'contract.json',Path(c['source_manifest']['path']),Path(c['monthly_manifest']['path'])]+([state]if state.exists()else[]):io.charge(str(f),f.stat().st_size,'read')
    memory=Memory(c['memory_caps']);exitcode=1
    def stop(*_):raise TimeoutError('1800S_LIMIT_CHECKPOINT_RETAINED_NO_AUTO_SOURCE_REPLAY')
    signal.signal(signal.SIGALRM,stop);signal.setitimer(signal.ITIMER_REAL,max(.001,c['limits']['seconds']-(time.monotonic()-started)))
    try:
        with io:
            c,proof=gate(a.receipt,a.receipt_sha256,a.code_ready_sha256);atomic_json(root/'preflight.json',proof)
            atomic_json(root/'runtime_start.json',{'PID':os.getpid(),'run_id':a.run_id,'command':sys.argv,'start_monotonic':started,'project_version':N.VERSION});print('ACTUAL_GATES_PASS_PID',os.getpid(),flush=True)
            if shutil.disk_usage(root).free<c['limits']['free_disk']:raise GateError('INSUFFICIENT_FREE_DISK')
            memory.sample('after_all_gates_before_payload')
            io.authorized=True;boundary=Boundary(root,io,identity,a.resume)
            if sha(c['target_age_output']['path'])!=c['target_age_output']['sha256']:raise GateError('TARGET_KEYS_PAYLOAD_DRIFT')
            targets={r['permaticker']for r in json.loads(Path(c['target_age_output']['path']).read_text())}
            if len(targets)!=c['scope']['targets']:raise GateError('TARGET_POOL_NOT_2590')
            if sha(c['calendar']['path'])!=c['calendar']['sha256']:raise GateError('CALENDAR_PIN')
            with gzip.open(c['calendar']['path'],'rt')as f:cal=list(csv.DictReader(f))
            monthlabels=[f'{i//12}-{i%12+1:02}'for i in range(N.K.month_index('1997-12'),N.K.month_index('2020-12')+1)];clocks=N.month_clocks(cal,monthlabels,datetime.fromisoformat(c['clock']))
            from engine import pipeline
            pipeline(sources['parts'],monthly['parts'],targets,clocks,root,c,io,memory,boundary);exitcode=0
    except BaseException as e:atomic_json(root/'FAILED_RETAINED.json',{'error':repr(e),'automatic_replay':False});raise
    finally:
        signal.setitimer(signal.ITIMER_REAL,0)
        with io:
            io.stage='audit'
            atomic_json(root/'IO.json',io.report());atomic_json(root/'memory.json',memory.report());atomic_json(root/'exit.json',{'PID':os.getpid(),'exit_code':exitcode,'elapsed':time.monotonic()-started})
            atomic_json(root/'audit_end.json',{'used_after_reports_before_this_record':io.used.copy(),'caps':io.caps,'report_selfwrite_counted_for_enforcement':True})
if __name__=='__main__':main()
