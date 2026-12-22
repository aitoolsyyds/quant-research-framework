"""Public fixture for a one-approval wave, reusing B108's metadata checks."""
from hashlib import sha256
import json
from pathlib import Path
import re
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
V108=NUM/'B_MONTH61后续60桶通用结果比较准备_v108'
B108_MAN='3172a60f92a229b2b0072b1bee7450edbd29bea35ae79bfb90b8485ed5beb20c'
B108_CODE='e1e98bb07f0bc649b18e52d3f1bae63185e59a2d8fe157f4475fa6eb8247ff26'
BUILD_FIELDS=('profile','checkpoint_schema_version','batch_axis_code_sha256','verifier_sha256','launcher_sha256','runtime_config_sha256')

def need(ok,why):
    if not ok:
        raise ValueError(why)

def canon(obj):
    return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()

def digest(obj):
    return sha256(canon(obj)).hexdigest()

def frozen_b108():
    pack=(V108/'delivery_manifest.json').read_bytes()
    need(sha256(pack).hexdigest()==B108_MAN,'EXACT_B108_MANIFEST')
    p=V108/'compare.py'
    pin,=[p0 for p0 in json.loads(pack)['files'] if p0['path']==str(p)]
    raw=p.read_bytes()
    need(len(raw)==pin['bytes'] and sha256(raw).hexdigest()==pin['sha256']==B108_CODE,'EXACT_B108_CODE')
    m=ModuleType('_b116_frozen_b108')
    m.__file__=str(p)
    exec(compile(raw,str(p),'exec'),vars(m))
    return m

def path_under(p,root):
    p,root=Path(p),Path(root)
    need(p.is_absolute() and p==p.resolve() and root==root.resolve() and p.is_relative_to(root),'NO_SCOPE_ESCAPE')
    return p

def policy_slots(p,w):
    """The production-proof shape is tested in ARTIFICIAL mode only."""
    need(p['status']=='B116_ARTIFICIAL_POLICY_FIXTURE_ONLY' and p['origin']=='ARTIFICIAL'
         and p['actual_execution_released'] is False and p['effects'] is False,
         'PUBLIC_TEST_MODE_ONLY_NO_RUNTIME_AUTHORITY')
    need(p['caps']==w.CAPS and p['threads']==2 and p['parallel_comparators']==1,'FIXED_COMPARISON_BUDGET')
    fixture=HERE/'artificial'
    for root in ('archive','native','production_runs'):
        path_under(p[root],fixture)
    need(Path(p['native']).name=='native' and Path(p['native']).parent.parent==Path(p['wave']['path']).parent,
         'EXACT_WAVE_NATIVE_ROUTE')
    path_under(w.ref_path(p['wave']),fixture)
    path_under(w.ref_path(p['production_release_index']),fixture)
    need(set(p['builds'])==set(BUILD_FIELDS),'EXACT_PRODUCTION_BUILD_FIELDS')
    need(len({x['slot'] for x in p['slots']})==len(p['slots']) and p['slots'],'NO_DUPLICATE_WAVE_SLOTS')
    out={}
    for s in p['slots']:
        b,y=s['bucket'],s['year']
        token=f'{b:02}_{y}'
        need(type(b) is int and b in w.BUCKETS and type(y) is int and y in w.YEARS and (b,y) not in w.OVERLAY,
             'ONLY_APPROVED_BASE_BUCKET_YEARS')
        need(s['slot']==token and s['formal_keys']>0 and 0<s['sample_keys']<=s['formal_keys']
             and re.fullmatch('[0-9a-f]{64}',s['full_keys_sha256'])
             and re.fullmatch('[0-9a-f]{64}',s['sample_keys_sha256']),'VALID_FROZEN_ANNUAL_AXIS')
        need(Path(s['result_ready_path'])==Path(p['archive'])/f'job_{token}'/'RESULT_READY.json'
             and Path(s['run_path'])==Path(p['production_runs'])/token,'EXACT_OWNER_PATHS')
        need(s['builds']==p['builds'] and path_under(w.ref_path(s['expected_ready']),fixture)
             and path_under(w.ref_path(s['annual_production_release']),fixture)
             and s['expected_ready'] in p['expected_ready_by_bucket'].values()
             and s['expected_ready']==p['expected_ready_by_bucket'][str(b)],
             'APPROVED_ORACLE_AND_BUILD')
        out[token]=s
    return out

def snapshot(path,cap):
    """Read only control JSON with a stable identity. Partial publication can wait."""
    path=Path(path)
    before=path.stat()
    need(before.st_size<=cap,'CONTROL_BYTES_CAP')
    raw=path.read_bytes()
    after=path.stat()
    ident=lambda s:(s.st_size,s.st_mtime_ns,s.st_ino,s.st_dev)
    need(ident(before)==ident(after) and len(raw)==after.st_size,'WAIT_UNSTABLE_METADATA')
    return json.loads(raw),dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())

def declared_cap(p,used):
    need(sum(used)<=p['caps']['control'],'COMBINED_CONTROL_CAP')

def collect_artificial(w,v,p,slot,ctx):
    s=policy_slots(p,w).get(slot)
    need(s is not None,'NOT_IN_THIS_APPROVED_WAVE')
    rr=ctx['annual']['release_ref']
    expected=ctx['expected']
    estimate=ctx['summary']
    need(ctx['bucket']==s['bucket'] and ctx['year']==s['year'] and expected==s['expected_ready']
         and rr==s['annual_production_release'] and ctx['annual']['release']['run_path']==s['run_path']
         and (estimate['full_keys'],estimate['sample_keys'],estimate['full_sha'],estimate['sample_sha'])
             ==(s['formal_keys'],s['sample_keys'],s['full_keys_sha256'],s['sample_keys_sha256'])
         and ctx['builds']==s['builds']
         and {name:ctx['annual']['release'][name] for name in BUILD_FIELDS}==s['builds']
         and ctx['annual']['release']['independent_expectations_sha256']==expected['sha256'],
         'EXACT_PREAPPROVED_YEAR_ORACLE_BUILD_AND_KEY_SCOPE')
    ready_path=Path(s['result_ready_path'])
    if not ready_path.is_file():
        return dict(state='WAIT_COMPLETION',slot=slot,oracle_body_opens=0,production_body_opens=0)
    ready,ready_ref=snapshot(path_under(ready_path,p['archive']),p['caps']['control'])
    root=ready_path.parent
    want={'manifest':'delivery_manifest.json','result':'production_result.json'}
    need(set(ready)=={'status',*want},'EXACT_COMPLETE_YEAR_ENVELOPE')
    for key,name in want.items():
        need(w.ref_path(ready[key])==root/name,'EXACT_READY_SIBLING_PATH')
    mf_ref,pr_ref=ready['manifest'],ready['result']
    declared_cap(p,[ready_ref['bytes'],mf_ref['bytes'],pr_ref['bytes']])
    manifest=json.loads(w.read(root/'delivery_manifest.json',mf_ref))
    prod=json.loads(w.read(root/'production_result.json',pr_ref))
    item=dict(bucket=s['bucket'],year=s['year'],job_id=slot,manifest=mf_ref,result_ready=ready_ref,production_result=pr_ref)
    envelope,exit_ref,log_ref=w.native_refs(ready,manifest,prod,item,Path(p['wave']['path']),ctx['annual'])
    need(w.ref_path(exit_ref)==Path(p['native'])/f'exit_{slot}.json'
         and w.ref_path(log_ref)==Path(p['native'])/f'native_{slot}.log',
         'ONLY_APPROVED_NATIVE_OWNER')
    note=json.loads(w.read(w.ref_path(exit_ref),exit_ref))
    w.check_native(note,envelope,ctx['job'],rr,slot)
    run,result_pins,commit_pins,bytag=v.check_product(envelope,ctx['annual'],ctx['summary'],s['year'])
    need(run==Path(s['run_path']) and envelope['identity'] and set(bytag)==set(ctx['approved_parts']),
         'COMPLETE_PLANNED_COMMIT_CLOSURE')
    for ref in (*result_pins,*commit_pins):
        pat=path_under(w.ref_path(ref),run)
        need(pat.stat().st_size==ref['bytes'],'FROZEN_FILE_STAT_BEFORE_DECODER')
    source=ctx['refs']
    fixed_oracle=['verified_input_v1/sample_prefix.parquet','expected_v1/expected_rows.jsonl.gz','expected_v1/dependency_nodes.jsonl.gz']
    need(all(k in source for k in fixed_oracle),'EXACT_EXPECTATION_FIXTURE_DECLARATIONS')
    quote=sum(r['bytes'] for r in result_pins)+sum(source[k]['bytes'] for k in fixed_oracle)+301548
    need(quote<=p['caps']['encoded'],'PREDECODER_ENCODED_CAP')
    declared_cap(p,[ready_ref['bytes'],mf_ref['bytes'],pr_ref['bytes'],exit_ref['bytes'],ctx['declared_metadata_bytes'],
                    sum(x['bytes'] for x in commit_pins)])
    packet=dict(status='MACHINE_DERIVED_ARTIFICIAL_READSET_NOT_A_CONTROLLER_RELEASE',
       bucket=s['bucket'],production_release_index=p['production_release_index'],
       independent_expected_ready_sha256=expected['sha256'],efficacy=False,years=[item])
    binding=digest(dict(policy=digest(p),item=item,expected=expected,production_build=s['builds'],
                        matching_commit_pins=commit_pins,matching_result_pins=result_pins,readset=packet))
    return dict(state='CANDIDATE_PINNED',slot=slot,binding=binding,readset_candidate=packet,
        identity=envelope['identity'],formal_keys=s['formal_keys'],sample_keys=s['sample_keys'],
        content_bound=list(result_pins),commits=commit_pins,encoded_upper=quote,
        stable_native_exit=0,oracle_body_opens=0,production_body_opens=0)

def decide(candidate,previous):
    if candidate['state']=='WAIT_COMPLETION':
        return 'WAIT'
    need(candidate['state']=='CANDIDATE_PINNED','CANDIDATE_REQUIRED')
    if previous is None:
        return 'START_ONCE'
    need(previous['binding']==candidate['binding'],'SAME_SLOT_HAS_CHANGED_PINS')
    if previous['status']=='VERIFIED':
        return 'ALREADY_VERIFIED'
    return 'PRESERVE_ATTEMPT_NO_AUTOMATIC_REPLAY'

def verified(candidate,exit_code,report):
    need(candidate['state']=='CANDIDATE_PINNED','NO_VERIFICATION_FROM_TASK_CREATION')
    need(exit_code==0 and report['numeric_receipt_complete'] is True
         and report['identity']==candidate['identity'] and report['full_keys']==candidate['formal_keys']
         and report['sample_keys']==candidate['sample_keys'] and report['differences']=={'structure':0,'sample':0},
         'INDEPENDENT_NUMERIC_COMPARISON_REQUIRED')
    return dict(status='VERIFIED',binding=candidate['binding'])

