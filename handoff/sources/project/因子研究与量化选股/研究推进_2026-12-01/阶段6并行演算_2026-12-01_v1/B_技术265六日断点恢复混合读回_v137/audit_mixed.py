"""Read only exact committed C133 retained and fresh members with the frozen B129/B130 audit."""
import ast
import csv
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parent.parent/'中控'/'新中控接手_2026-12-01'
B129=NUM/'B_技术265六日校准独立验收准备_v129'
B130=NUM/'B_技术265六日校准72样本策略_v130'
C127=NUM/'C_技术265六日固定参考边界修复_v127'/'real_reference_v1'
C133=NUM/'C_技术265两桶断点恢复准备_v133'
RUN=C133/'real_fixed_reference_recovery_v1'
RELEASE=dict(path=str(CTL/'C133六日技术265断点恢复实际放行_v1.json'),bytes=1791,
             sha256='526dbdf6dc523c4054668ce9301f83f5bc06637290c5e768b1a933c68e6a184a')
POLICY=dict(path=str(B130/'SAMPLE_POLICY.json'),bytes=9562,
            sha256='732c884f7c4ef21863218bb97653eaeb443a93ef70e06ffc9d297119bcaa4e5e')
CAP=dict(control=32<<20,checkpoint=12<<20,bucket=320<<20,decoded_gzip=64<<20,
         decoded_arrow=256<<20,rss=1<<30,output=16<<20,reserve=8<<30,threads=2)
STATUS='ROOT_RELEASED_B137_C133_EXACT_COMMITTED_MIXED_OUTPUTS_ONLY'
MODE='all_eligible_observation_days'


def require(ok,why):
    if not ok:raise ValueError(why)


def pin(path,raw):
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def frozen_code(path,size,h):
    raw=path.read_bytes()
    require((len(raw),sha256(raw).hexdigest())==(size,h),'EXACT_FROZEN_AUDIT_CODE')
    return raw.decode()


def load_base():
    """Independent calculation, typed seed, ordered codec and tolerance stay in B129."""
    names=[('sample_policy.py','sample_policy',1306,'82574c0042100d24a7a0724a6f1252c14832940e8d410b8466f4f6d9b6e2ba87'),
           ('audit_with_sample_policy.py','_b137_b130',4597,'f6b02bf7c9d6fce15b8c4ce23c8026ccc450dba1e350d157cf733592a2396a08')]
    old=sys.modules.get('sample_policy')
    try:
        for file,name,n,h in names:
            path=B130/file; text=frozen_code(path,n,h)
            mod=ModuleType(name);mod.__file__=str(path)
            if name=='sample_policy':
                sys.modules[name]=mod
            exec(compile(text,str(path),'exec'),vars(mod))
    finally:
        if old is None:sys.modules.pop('sample_policy',None)
        else:sys.modules['sample_policy']=old
    base=mod.original_audit()
    base.CAP=CAP
    return base,mod


def common(base,policy_mod,ledger):
    def read(ref):return base.read(ref,Path(ref['path']),ledger)
    def obj(ref):return json.loads(read(ref))
    auth=obj(RELEASE)
    require(auth['status']=='ROOT_RELEASED_C133_FIXED_REFERENCE_RECOVERY'
            and auth['out']==str(RUN) and auth['effects'] is auth['native_first_enabled'] is False
            and auth['keys']==162108 and auth['caps']['max_workers']==1 and auth['caps']['original_source_reads']==0,
            'EXACT_C133_RELEASE_AND_FIXED_SCOPE')
    plan_ref=auth['recovery_plan']
    require(Path(plan_ref['path'])==C133/'recovery_plan.json','EXACT_C133_PLAN_PATH')
    plan=obj(plan_ref)
    require(plan['bindings']['readset']==base.READSET and plan['proposed']==auth['caps']
            and plan['effects'] is False,'EXACT_C133_PLAN_AND_READSET')
    old_ref=plan['bindings']['original_release']
    require(Path(old_ref['path']).parent==CTL,'ORIGINAL_RELEASE_AUTHORITATIVE_ROOT')
    old=obj(old_ref)
    require(old['status']=='ROOT_RELEASED_C127_SIX_PRICE_DATES_TWO_BUCKETS_FIXED_REFERENCE'
            and old['out']==str(C127) and old['readset']==base.READSET and old['profiles']==[base.PROFILE]
            and old['effects'] is old['native_first_enabled'] is False,'EXACT_C127_CHECKPOINT_BINDING')
    scope=obj(base.READSET)
    calendar=list(csv.DictReader(gzip.decompress(read(scope['calendar'])).decode('utf-8-sig').splitlines()))
    frozen=obj(POLICY)
    policy_mod.bind(base,frozen,MODE)
    prepared=base.setup(scope,calendar)
    require(len(prepared[-1])*3==72 and all(sum(q[0]==b for q in prepared[-1])*3==36 for b in (35,44)),
            'EXACT_PREDECLARED_72_TWO_BUCKET_SAMPLES')
    catalog,bounds,*_=prepared
    old_kept={p['native']:p for p in plan['retained']}
    missing={p['native']:p for p in plan['missing']}
    require(len(old_kept)==len(plan['retained'])==63 and len(missing)==len(plan['missing'])==11
            and set(old_kept).isdisjoint(missing)
            and set(old_kept)|set(missing)=={r['native'] for r in bounds[35]['targets']}
            and len(bounds[44]['targets'])==63
            and plan['first_read_44']==[p['pin'] for p in bounds[44]['parts']],
            'EXACT_RETAINED_MISSING_AND_FRESH_NATIVE_UNIVERSE')
    key_census=plan['key_census']
    for roster,count,hash_key in ((old_kept,'retained','retained_sha256'),(missing,'missing_35','missing_sha256')):
        keys=sorted(k for r in bounds[35]['targets'] if r['native'] in roster
                    for k in base.grid(r['native'],r['dates'],catalog))
        require(len(keys)==key_census[count] and base.digest(keys)==key_census[hash_key],
                'EXACT_RETAINED_AND_FRESH_BUCKET35_KEYS')
    require([key_census[k] for k in ('bucket_35_sha256','bucket_44_sha256')]==
            [bounds[b]['keys_sha256'] for b in (35,44)] and key_census['total']==162108,'EXACT_TWO_BUCKET_KEY_CENSUS')
    return old_ref,plan,prepared


def basic(ref):
    return {k:ref[k] for k in ('path','bytes','sha256')}


def map_pins(base,ticket,commit,index,bound,old_root,new_root,kept,missing):
    """Bind both explicit inventories to the committed indexes before any body opens."""
    n=ticket['bucket']
    require(n in (35,44) and n==bound['bucket'],'EXACT_BUCKET')
    targets={r['native']:r for r in bound['targets']}
    items={Path(r['path']).name:r for r in commit['files']}
    checkpoints={r['native']:r for r in index}
    require(len(targets)==len(bound['targets'])==len(items)==len(commit['files'])==len(checkpoints)==len(index)
            and set(items)=={f'{x}.native.json.gz' for x in targets} and set(checkpoints)==set(targets)
            and commit['files']==ticket['result_members'],'EXACT_COMPLETE_SIGNED_RESULT_AND_CHECKPOINT_MEMBERS')
    if n==35:
        require(set(kept).isdisjoint(missing) and set(kept)|set(missing)==set(targets),'EXACT_RETAINED_FRESH_PARTITION')
    else:
        require(not kept and not missing,'BUCKET44_ALL_FRESH')
    cache=[dict(path=p['pin']['path'],bytes=p['pin']['bytes'],returned=True,pin_verified=True) for p in bound['parts']]
    require(commit['role']==base.PROFILE and commit['keys']==bound['keys'] and commit['keys_sha256']==bound['keys_sha256']
            and commit['cache_objects']==cache
            and set(commit['states'])<={'FINITE','SOURCE_NULL','HELD'}
            and sum(commit['states'].values())==commit['keys'],'EXACT_COMMIT_KEYSET_PROFILE_AND_PREPARED_LEDGER')
    bodies=[]; bound_checkpoints=[]
    for ck in index:
        x=ck['native'];t=targets[x]
        f=items[f'{x}.native.json.gz']
        result=(old_root if x in kept else new_root)/f'bucket_{n}'/f'{x}.native.json.gz'
        folder=(old_root if n==35 else new_root)/f'bucket_{n}'/'native_checkpoints'/str(x)
        body=ck['body']|dict(path=str(folder/'window.parquet'))
        require(base.pin_path(f,result) and f['keys']==316*len(t['dates'])
                and base.pin_path(ck['manifest'],folder/'window_manifest.json')
                and base.pin_path(body,folder/'window.parquet') and body['bytes']<=CAP['checkpoint'],
                'NATIVE_OUTPUT_OR_CHECKPOINT_PATH_ESCAPE')
        if n==35:
            old=(kept|missing)[x]
            require(old['checkpoint_manifest']==ck['manifest'] and old['checkpoint_body']==body
                    and (x not in kept or basic(f)==old['contents']),'UNCHANGED_C127_MEMBER_PIN')
        bound_checkpoints.append(dict(native=x,manifest=ck['manifest'],body=body))
        bodies+= [f,body]
    all_paths=[p['path'] for p in bodies]+[p['manifest']['path'] for p in bound_checkpoints]
    require(bound_checkpoints==ticket['checkpoint_members'] and len(all_paths)==len(set(all_paths)),
            'EXACT_SIGNED_CHECKPOINT_INVENTORY_AND_UNIQUE_FILE_PATHS')
    size=sum(x['bytes'] for x in bodies)
    require(size==ticket['encoded_body_bytes'] and size<=CAP['bucket'],'EXACT_PREOPEN_ENCODED_BODY_BUDGET')
    return targets,items,checkpoints


def mixed_function(base):
    """Patch the original function's control/path inputs, preserving its audited loop."""
    src=frozen_code(B129/'audit_c127.py',14193,'de79b0d70821b70d4e617e092d1d0d5edce983a70d7a0c60293b358cda3bd438')
    node=next(n for n in ast.parse(src).body if isinstance(n,ast.FunctionDef) and n.name=='audit_bucket')
    body=ast.get_source_segment(src,node)
    for a,b in [
        ("commit=json.loads(read(ticket['commit'],folder/'COMMIT.json',ledger))\n    index=json.loads(read(ticket['checkpoints'],folder/'CHECKPOINTS.json',ledger))\n    targets,items,checkpoints=preflight(commit,index,bound,folder)",
         "commit,targets,items,checkpoints=authority['prebound'][bucket]"),
        ("ck_folder=folder/'native_checkpoints'/str(native)","ck_folder=Path(ck['manifest']['path']).parent"),
        ("read(pin,folder/f'{native}.native.json.gz',ledger,category='result',bucket=bucket)",
         "read(pin,Path(pin['path']),ledger,category='result',bucket=bucket)"),
    ]:
        require(body.count(a)==1,'EXACT_ORIGINAL_ADAPTER_ANCHOR')
        body=body.replace(a,b)
    exec(compile(body,str(B129/'audit_c127.py')+':B137_PATH_BINDING','exec'),vars(base))
    return base.audit_bucket


def run(path,h):
    import pyarrow as pa
    base,policy=load_base()
    require(path.parent==CTL and path==path.resolve() and path.is_file(),'ROOT_EXACT_RELEASE_PATH')
    ledger=[]
    root=pin(path,b'')
    root.update(bytes=path.stat().st_size,sha256=h)
    def obj(ref,path=None):
        return json.loads(base.read(ref,Path(ref['path']) if path is None else path,ledger))
    note=obj(root,path)
    require(note['status']==STATUS and note['scope_release']==RELEASE and note['sample_policy']==POLICY
            and note['sample_mode']==MODE and note['resource_caps']==CAP and note['effects'] is False,
            'EXACT_SIGNED_READ_SCOPE')
    ready=obj(note['audit_code_ready'],HERE/'CODE_READY.json')
    mf=obj(ready['manifest'],HERE/'delivery_manifest.json')
    base.read(mf['members']['audit_mixed.py'],HERE/'audit_mixed.py',ledger)
    require(shutil.disk_usage(HERE).free>=CAP['reserve']+CAP['output'],'DISK_RESERVE')
    own=HERE/f'actual_{h[:12]}';own.mkdir()
    outcome=dict(status='FAILED_OR_PARTIAL',pid=os.getpid(),argv=sys.argv,release=root,effects=False,
                 source_quote_reads=0,other_prepared_reads=0,results=[],ledger=ledger)
    print(f'B137_START pid={os.getpid()} release={h}',flush=True)
    try:
        pa.set_cpu_count(2);pa.set_io_thread_count(2)
        old_ref,plan,prepared=common(base,policy,ledger)
        tickets=note['buckets']
        buckets=[t['bucket'] for t in tickets]
        require(buckets in [[35],[44],[35,44]],'SIGNED_COMPLETE_BUCKET_SCOPE')
        final=note.get('producer_ready')
        native=note.get('producer_native_exit')
        if buckets==[35,44]:require(final is not None and native is not None,'COMPLETE_RUN_EXIT_AND_READY_REQUIRED')
        if final is not None:
            final=obj(final,RUN/'READY.json')
            require(final['profile']==base.PROFILE and final['keys']==162108 and final['effects'] is False
                    and final['source_reads']==final['native_first_rows']==0 and final['recovery_release']==RELEASE
                    and all(t['commit'] in final['commits'] for t in tickets),'EXACT_C133_READY')
            require(native is not None,'PRODUCER_NATIVE_EXIT_REQUIRED_WITH_READY')
            require(Path(native['path']).parent in (CTL,RUN),'EXACT_PRODUCER_NATIVE_CONTROL_PATH')
            doc=obj(native)
            require(doc['pid']==final['pid'] and doc['exit']==0,'ACTUAL_PRODUCER_EXIT0')
        old_failure=plan['bindings']['original_failure']
        if 35 in buckets:
            require(note['original_failure']==old_failure,'PRESERVE_ORIGINAL_FAILED_TRANSACTION')
            failed=obj(old_failure,C127/'FAILURE.json')
            old_cache=obj(plan['bindings']['old_cache_ledger'],C127/'bucket_35'/'cache_ledger.json')
            require(not failed['commits'] and failed['ledger']==old_cache,'ORIGINAL_INCOMPLETE_35_CONTROLS')
        approved={}
        union=set()
        for t in tickets:
            b=t['bucket']
            commit=obj(t['commit'],RUN/f'bucket_{b}'/'COMMIT.json')
            cp=plan['bindings']['old_checkpoint_index'] if b==35 else t['checkpoints']
            expected_path=(C127 if b==35 else RUN)/f'bucket_{b}'/'CHECKPOINTS.json'
            require(t['checkpoints']==cp,'EXACT_APPROVED_CHECKPOINT_INDEX_IDENTITY')
            index=obj(cp,expected_path)
            old_scope={x['native']:x for x in plan['retained']} if b==35 else {}
            missing={x['native']:x for x in plan['missing']} if b==35 else {}
            members=map_pins(base,t,commit,index,prepared[1][b],C127,RUN,old_scope,missing)
            paths={x['path'] for x in t['result_members']}|{x[k]['path'] for x in t['checkpoint_members'] for k in ('body','manifest')}
            require(union.isdisjoint(paths),'NO_CROSS_BUCKET_DUPLICATE_READ')
            union.update(paths)
            approved[b]=(commit,*members)
        audit=mixed_function(base)
        for t in tickets:
            outcome['results'].append(audit(t,RUN,dict(producer_release=old_ref,prebound=approved),prepared,ledger))
        require(all(x['passed'] for x in outcome['results']),'STRUCTURAL_OR_LITERAL_DIFFERENCES_RETAINED')
        outcome['status']='PASS_C133_COMMITTED_FIXED_REFERENCE'
    except BaseException as exc:
        outcome['exception']=repr(exc)
        raise
    finally:
        outcome['peak_rss_bytes']=base.rss()
        raw=base.wire(outcome)+b'\n'
        require(len(raw)<=CAP['output'],'RECOVERY_AUDIT_RESULT_CAP')
        with (own/'result.json').open('xb') as f:f.write(raw)
        print(json.dumps(dict(status=outcome['status'],result=pin(own/'result.json',raw))),flush=True)


if __name__=='__main__':
    require(len(sys.argv)==3,'audit_mixed.py ROOT_EXACT_READ_RELEASE SHA')
    run(Path(sys.argv[1]),sys.argv[2])
