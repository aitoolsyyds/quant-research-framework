"""New-version postprojection continuation; original D27 pending never edited."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,hashlib,argparse,time,os,signal,gzip,csv
from dataclasses import asdict
HERE=Path(__file__).resolve().parent;D27=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_Beta全范围实际runner_v27');sys.path.insert(0,str(D27))
from support import sha,load_module,GateError,Spool,atomic_json,N
from runtime import IO,Memory,Boundary,RecoveryHold
from engine import betas
from footer_reader import RawFooterReader
from block_consumer import make_index,consume_block

def gate(receipt_path,receipt_sha,ready_sha):
    p=Path(receipt_path).resolve();control=HERE.parents[2]/'中控/新中控接手_2026-12-01'
    if p.parent!=control or sha(p)!=receipt_sha:raise GateError('EXACT_CONTROLLER_AUTHORITY_REQUIRED')
    r=json.loads(p.read_text());c=json.loads((HERE/'recovery_contract.json').read_text())
    if r.get('status')!=c['authority_status_required']:raise GateError('OLD_AUTHORITY_NOT_CONTINUATION_PERMISSION')
    for key in ['projection_boundary','new_cumulative_IO_caps_proposed','cumulative_charged_baseline_upper_bound','new_source_body_read_cap','project_version']:
        if r.get(key)!=c[key]:raise GateError('CONTINUATION_SCOPE_MISMATCH:'+key)
    if r.get('recovery_contract_sha256')!=sha(HERE/'recovery_contract.json')or r.get('CODE_READY_sha256')!=ready_sha or sha(HERE/'CODE_READY.json')!=ready_sha:raise GateError('CONTINUATION_CONTRACT_CODE_PIN')
    manifest=json.loads((HERE/'CODE_READY.json').read_text())['manifest']
    if r.get('code_manifest')!=manifest or sha(manifest['path'])!=manifest['sha256']:raise GateError('CODE_MANIFEST_BINDING')
    for pin in json.loads(Path(manifest['path']).read_text())['files']+[c['projection_boundary'],c['projection_manifest'],c['block_plan'],c['old_contract']]:
        if Path(pin['path']).stat().st_size!=pin['bytes']or sha(pin['path'])!=pin['sha256']:raise GateError('FROZEN_METADATA_DRIFT')
    if r.get('explicit_import_verified_source_only_boundary')is not True or r.get('old_pending_remains_readonly')is not True:raise GateError('EXPLICIT_NEW_BOUNDARY_ADOPTION_REQUIRED')
    proof=json.loads(Path(c['projection_boundary']['path']).read_text())
    for key in ['old_exit','old_failed_checkpoint','old_audit_end','old_CODE_READY','footer_evidence']:
        pin=proof[key]
        if sha(pin['path'])!=pin['sha256']:raise GateError('PARENT_STATE_DRIFT:'+key)
    old=json.loads(Path(c['old_contract']['path']).read_text())
    parent_ready=json.loads(Path(proof['old_CODE_READY']['path']).read_text());parent_manifest=parent_ready['manifest']
    if sha(parent_manifest['path'])!=parent_manifest['sha256']:raise GateError('PARENT_CODE_MANIFEST_DRIFT')
    for pin in json.loads(Path(parent_manifest['path']).read_text())['files']+old['support_pins']:
        if Path(pin['path']).stat().st_size!=pin['bytes']or sha(pin['path'])!=pin['sha256']:raise GateError('PARENT_IMPLEMENTATION_SUPPORT_DRIFT')
    v16=json.loads(Path(old['v16_contract']).read_text());sys.path.insert(0,str(Path(v16['stage5_reader']).parent));module=load_module('d28_actual_Stage5',v16['stage5_reader']);reader=module.Stage5Reader();identity=reader.guard_identity();decisions=[]
    for sid,role,fields in v16['original_qualifications']:
        if sid!=c['source_id']:continue
        d=reader.read_for_use(sid,role,purpose='stage6_numeric_validation',**identity,binding={'fields':fields},stage5_approval=v16['stage5_approval'])
        if not d.allowed:raise GateError('ORIGINAL_STAGE5_REJECT')
        decisions.append(asdict(d))
    if len(decisions)!=1:raise GateError('EXPECTED_ONE_ORIGINAL_BETA_ROLE')
    return c,old,decisions

def verify_projection(parts,root,boundary):
    key='import_verified_projection';proof=root/'verified_projection.json'
    if key in boundary.completed:
        receipt=json.loads((root/'verified_projection.receipt.json').read_text())
        if sha(proof)!=receipt['sha256']:raise RecoveryHold('IMPORTED_PROJECTION_PROOF_HASH_DRIFT')
        saved=json.loads(proof.read_text());assert len(saved['files'])==len(parts)
        if {p['path']for p in saved['files']}!={p['path']for p in parts}:raise RecoveryHold('IMPORTED_PROJECTION_PATH_SET_DRIFT')
        for p in saved['files']:
            st=Path(p['path']).stat()
            if(st.st_size,st.st_mtime_ns)!=(p['bytes'],p['mtime_ns']):raise RecoveryHold('VERIFIED_PROJECTION_STAT_DRIFT')
        return
    boundary.begin(key);records=[]
    for p in parts:
        f=Path(p['path']);st=f.stat()
        if(st.st_size,st.st_mtime_ns)!=(p['bytes'],p['mtime_ns']):raise RecoveryHold('SOURCE_SPOOL_STAT_DRIFT')
        h=hashlib.sha256()
        with f.open('rb')as source:
            remaining=st.st_size
            while remaining:
                block=source.read(min(8388608,remaining))
                if not block:raise IOError('SHORT_SPOOL_HASH_READ')
                h.update(block);remaining-=len(block)
        if h.hexdigest()!=p['sha256']:raise RecoveryHold('FRESH_COMMIT_SPOOL_SHA_MISMATCH')
        records.append({'path':str(f),'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'sha256':p['sha256']})
    atomic_json(proof,{'status':'VERIFIED_ALL_OWN_SPOOLS_NOT_ORIGINAL_SOURCE','count':len(parts),'files':records});atomic_json(root/'verified_projection.receipt.json',{'sha256':sha(proof)});boundary.commit(key)

def run_consumption(c,old,projection,monthly,root,io,mem,boundary,clocks=None,hook=lambda *_:None):
    import pyarrow as pa
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    threads={'Arrow_CPU_threads':pa.cpu_count(),'Arrow_IO_threads':pa.io_thread_count()}
    if threads!={'Arrow_CPU_threads':2,'Arrow_IO_threads':2}:raise RuntimeError('ARROW_THREAD_CONFIG_DRIFT')
    atomic_json(root/'threads.json',threads)
    io.stage='verify_576_commits';verify_projection(projection['files'],root,boundary);hook('verified_projection_boundary')
    index,files=make_index(projection['files'])
    if clocks is None:
        cal=old['calendar']
        if sha(cal['path'])!=cal['sha256']:raise GateError('CALENDAR_DRIFT')
        with gzip.open(cal['path'],'rt')as f:calendar=list(csv.DictReader(f))
        clocks=N.month_clocks(calendar,[m for m in index if m!='__UNKNOWN_MONTH__'],__import__('datetime').datetime.fromisoformat(c['clock']))
    plan=json.loads(Path(c['block_plan']['path']).read_text());reader=RawFooterReader([p['path']for p in projection['files']],parsed_limit=c['limits']['parsed_metadata_objects'],allow_body=True);store=Spool(root/'tail_blocks');tails={}
    for i,b in enumerate(plan['blocks']):
        key=f'tailblock_{i}';ref={'projection_manifest':c['projection_manifest'],'months':b['months'],'native_version':N.VERSION}
        if key in boundary.completed:
            rec=store.existing(key,ref)
            if rec is None:raise RecoveryHold('MISSING_TAIL_BLOCK_COMMIT')
            tails.update(json.loads((root/'tail_blocks'/key/'values.json').read_text()));continue
        boundary.begin(key);stage=store.begin(key,ref);io.stage='tail_block_spool_read_math';values=consume_block(index,files,b['months'],clocks,reader,observer=lambda name,t:mem.sample(name,t));atomic_json(stage/'values.json',values);store.commit(key,ref,{'months':b['months'],'rows':sum(v['population_rows']for v in values.values())});boundary.commit(key);tails.update(values);print('TAIL_BLOCK_COMMITTED',i,b['months'],io.used,flush=True)
    if sha(old['target_age_output']['path'])!=old['target_age_output']['sha256']:raise GateError('TARGET_POOL_DRIFT')
    targets={r['permaticker']for r in json.loads(Path(old['target_age_output']['path']).read_text())};assert len(targets)==old['scope']['targets']
    io.stage='Beta_monthly_math';result=betas(monthly['parts'],targets,tails,clocks,root,old,io,mem,boundary)
    report={'status':'COMPLETE_POSTPROJECTION_NATIVE_BETA_WAIT_INDEPENDENT_ACCEPTANCE','source_cumulative_bytes':io.used['source'],'new_original_source_reads':0,'rows':len(targets),'Beta_parts':len(result),'reader':reader.report(),'threads':threads,'memory':mem.report(),'IO':io.report(),'coverage_increment':0}
    atomic_json(root/'result.json',report);return report

def main():
    started=time.monotonic();ap=argparse.ArgumentParser();ap.add_argument('--receipt',required=True);ap.add_argument('--receipt-sha256',required=True);ap.add_argument('--code-ready-sha256',required=True);ap.add_argument('--run-id',required=True);ap.add_argument('--resume',action='store_true');a=ap.parse_args()
    if not a.run_id or any(x not in 'abcdefghijklmnopqrstuvwxyz0123456789_-'for x in a.run_id):raise ValueError('BAD_RUN_ID')
    config_path=HERE/'recovery_contract.json';c=json.loads(config_path.read_text());projection=json.loads(Path(c['projection_manifest']['path']).read_text());old=json.loads(Path(c['old_contract']['path']).read_text());monthly=json.loads(Path(old['monthly_manifest']['path']).read_text());root=HERE/'runs'/a.run_id
    if root.exists()and not a.resume:raise RecoveryHold('NEW_UNIQUE_RUN_OR_EXPLICIT_CLEAN_RESUME_REQUIRED')
    root.mkdir(parents=True,exist_ok=True);identity={'receipt_sha256':a.receipt_sha256,'CODE_READY_sha256':a.code_ready_sha256,'recovery_contract_sha256':sha(config_path)};restored=c['cumulative_charged_baseline_upper_bound'];state=root/'checkpoint.json'
    if state.exists():
        s=json.loads(state.read_text())
        if s['identity']!=identity or s['pending']:raise RecoveryHold('UNCERTAIN_NEW_STAGE_NOT_AUTO_RESUMABLE')
        restored=s['used_upper_bound']
    payloads=[p['path']for p in projection['files']]+[p['path']for p in monthly['parts']]+[old['target_age_output']['path']];io=IO(HERE.parents[3],root,[],payloads,c['new_cumulative_IO_caps_proposed'],restored)
    for p in [config_path,config_path,Path(c['projection_manifest']['path']),Path(c['old_contract']['path']),Path(old['monthly_manifest']['path'])]+([state]if state.exists()else[]):io.charge(str(p),p.stat().st_size,'read')
    mem=Memory(c['memory_caps']);exitcode=1
    def timeout(*_):raise TimeoutError('D28_1800S_NO_AUTO_REPLAY')
    signal.signal(signal.SIGALRM,timeout);signal.setitimer(signal.ITIMER_REAL,max(.001,c['limits']['seconds']-(time.monotonic()-started)))
    try:
        with io:
            c,old,decisions=gate(a.receipt,a.receipt_sha256,a.code_ready_sha256);atomic_json(root/'preflight.json',{'original_Stage5':decisions,'all_gates_before_body':True,'old_pending_untouched':True,'new_source_body_cap':0});mem.sample('after_gate')
            atomic_json(root/'runtime_start.json',{'PID':os.getpid(),'command':sys.argv,'cumulative_baseline':c['cumulative_charged_baseline_upper_bound'],'source_new_read_cap':0});print('D28_GATES_PASS_PID',os.getpid(),flush=True)
            io.authorized=True;boundary=Boundary(root,io,identity,a.resume)
            run_consumption(c,old,projection,monthly,root,io,mem,boundary);exitcode=0
    except BaseException as e:atomic_json(root/'FAILED_RETAINED.json',{'error':repr(e),'no_auto_replay':True});raise
    finally:
        signal.setitimer(signal.ITIMER_REAL,0)
        with io:
            io.stage='audit';atomic_json(root/'IO.json',io.report());atomic_json(root/'memory.json',mem.report());atomic_json(root/'exit.json',{'PID':os.getpid(),'exit_code':exitcode,'elapsed':time.monotonic()-started});atomic_json(root/'audit_end.json',{'used_before_this_record':io.used.copy(),'old_pending_untouched':True})
if __name__=='__main__':main()
