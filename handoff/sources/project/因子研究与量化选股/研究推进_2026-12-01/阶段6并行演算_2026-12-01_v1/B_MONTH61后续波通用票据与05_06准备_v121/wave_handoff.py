"""Parameterize the frozen B118 ticket bridge using an exact approved wave policy."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
B101=NUM/'B_MONTH61后续60桶通用独立预期准备_v101'
BRIDGE=NUM/'B_MONTH61波内年度票据自动独验接入_v118'/'handoff.py'
BRIDGE_SHA='a880ca219f5ee5503e2bdd406574f064ccac414a35f93de86437181245e0e0c0'
SCHEDULE='d4865aeb9370606c488da2662e6d8b01062d226875c08c7342277fb3ce659db3'
BUCKETS=set(range(64))-{0,8,35,44}
OVERLAY={(b,y) for b in (27,30) for y in (2024,2025)}

def require(ok,why):
    if not ok:
        raise ValueError(why)

def original():
    from hashlib import sha256
    data=BRIDGE.read_bytes()
    require(sha256(data).hexdigest()==BRIDGE_SHA,'EXACT_FROZEN_B118_BRIDGE')
    m=ModuleType('_b121_frozen_b118')
    m.__file__=str(BRIDGE)
    exec(compile(data,str(BRIDGE),'exec'),vars(m))
    return m

def annual_map(rows,slots):
    result={(x['bucket'],x['year']):x for x in rows}
    require(len(rows)==len(result) and set(result)==slots,'EXACT_PLAN_SLOT_SET')
    return result

def load_policy(c,m,index_path,index_hash):
    """Only the issued controller index can select a policy and the approved adapter."""
    require(index_path.parent==CTL and index_path.suffix=='.json','ONLY_CONTROLLER_INDEX')
    raw,index_ref=c.exact(index_path,index_hash)
    idx=json.loads(raw)
    choice=idx.get('comparison') or {}
    require(idx['status']=='A101_EXACT_WAVE_JOBS_RELEASED'
        and idx['wave_contract']=='A104_EXACT_MONTH61_WAVE_V1'
        and idx['effect_authorized'] is False and idx['baseline_A92_unchanged'] is True
        and choice.get('mode')=='SERIAL_AFTER_COMPLETE_YEAR' and choice.get('max_parallel')==1
        and choice.get('efficacy') is False and choice.get('automatic_numeric_comparison_authorized') is True,
        'EXPLICIT_NUMERICAL_WAVE_ADOPTION_REQUIRED')
    c.declared(choice['comparator'],Path(__file__).resolve())
    policy_ref=choice['wave_policy']
    policy_path=m.path_of(policy_ref)
    require(policy_path.parent==CTL and policy_path.suffix=='.json','EXACT_CONTROLLER_WAVE_POLICY_PATH')
    policy=json.loads(c.declared(policy_ref,policy_path))
    require(policy['status']=='MONTH61_EXACT_BASE_WAVE_CONTROL_V1' and policy['effects'] is False
        and policy['caps']==dict(encoded=32*2**20,arrow=256*2**20,control=64*2**20,rss=2**30,output=64*2**20)
        and policy['threads']==2 and policy['max_parallel_comparators']==1 and policy['disk_reserve']==8*2**30
        and policy['production_parallel']==idx['max_parallel_processes']==2,'ORIGINAL_BOUNDED_RESOURCES')
    buckets,years=policy['buckets'],policy['years']
    require(buckets and all(type(b) is int and b in BUCKETS for b in buckets) and buckets==sorted(set(buckets))
        and years and all(type(y) is int and 2010<=y<=2025 for y in years)
        and years==sorted(set(years)),'CANONICAL_SUPPORTED_WAVE_AXIS')
    slots={(b,y) for b in buckets for y in years}
    require(not slots&OVERLAY,'OVERLAY_PENDING_NO_BASE_SUBSTITUTE')
    name=policy['wave_id'];archive=policy['archive']
    require(re.fullmatch('[a-z0-9_]{3,40}',name) and re.fullmatch('[a-z0-9_]{3,40}',archive)
         and archive==idx['archive'],'EXACT_WAVE_AND_ARCHIVE')
    require(idx['A104_manifest']==policy['production_code'] and idx['wave_plan']==policy['production_plan']
         and idx['wave_plan_manifest']==policy['production_plan_manifest']
         and idx['wave_config']==policy['production_config'],'IMMUTABLE_PRODUCTION_AND_PLAN_PINS')
    code_path=m.path_of(policy['production_code'])
    production=code_path.parent
    require(production.parent==NUM and code_path.name=='code_manifest.json','EXPECTED_PRODUCTION_WRAPPER_ROOT')
    code=json.loads(c.declared(policy['production_code'],code_path))
    issuer,=code['files']
    c.declared(issuer,production/'wave_run.py')
    pp=production/'waves'/name
    plan_manifest=json.loads(c.declared(policy['production_plan_manifest'],pp/'plan_manifest.json'))
    wave=json.loads(c.declared(policy['production_plan'],pp/'wave_plan.json'))
    require(plan_manifest['plan']==policy['production_plan'] and wave['config']==policy['production_config']
        and plan_manifest['status']=='A104_WAVE_PLANNED_METADATA_ONLY'
        and wave['status']=='A101_METADATA_ONLY_UNRELEASED' and wave['wave_id']==name
        and wave['A97_schedule_sha256']==SCHEDULE
        and wave['buckets']==buckets and wave['years']==years and len(slots)==plan_manifest['jobs']
        and wave['prepared_body_opens']==wave['factor_effect_calls']==0,'EXACT_A97_PUBLIC_PRODUCTION_PLAN')
    authoritative=policy['public_scope']
    ap=m.path_of(authoritative)
    require(ap.is_relative_to(NUM) and ap.parent.name==name and ap.name=='PUBLIC_SCOPE_READY.json',
            'DECLARED_PUBLIC_AXIS_OWNER')
    independent=json.loads(c.declared(authoritative,ap))
    require(independent['status']=='PUBLIC_A97_WAVE_SCOPE_LOCKED' and independent['A97_schedule']['sha256']==SCHEDULE
         and independent['prepared_body_opens']==independent['formula_calls']==0 and independent['effects'] is False
         and {r['bucket'] for r in independent['buckets']}==set(buckets),'INDEPENDENT_PUBLIC_AXIS')
    require(policy['expected_ready']==idx['bucket_independent_expected_ready']
         and set(policy['expected_ready'])=={str(b) for b in buckets},'EXACT_EXPECTATION_BUCKETS')
    expected={}
    for item in independent['buckets']:
        b=item['bucket']
        ref=policy['expected_ready'][str(b)]
        require(str(m.path_of(ref))==item['expected_ready_path'] and m.path_of(ref).is_relative_to(B101),
                'OWN_B101_ACTUAL_EXPECTATIONS')
        ready=json.loads(c.declared(ref,m.path_of(ref)))
        require(ready['status']=='EXPECTED_READY' and ready['bucket']==b and ready['effects'] is False
             and ready['production_result_opens']==ready['original_source_opens']==0
             and set(ready['years'])==set(map(str,years)),'FROZEN_COMPLETE_WAVE_EXPECTATION')
        registered={y['year']:y for y in item['annual']}
        require(len(registered)==len(item['annual'])==len(years) and set(registered)==set(years),'EXPECTED_ANNUAL_AXIS')
        for y in years:
            a=registered[y]
            e=ready['years'][str(y)]
            require((a['full_keys'],a['full_sha'],a['sample_keys'],a['sample_sha'])==(
                   e['full_keys'],e['full_key_sha256'],e['sample_keys'],e['sample_keys_sha256']),
                   'EXACT_FROZEN_NUMERIC_SAMPLE_AND_FORMAL_AXIS')
            expected[b,y]=a
    jobs=annual_map(wave['ordered_jobs'],slots)
    releases=annual_map(idx['releases'],slots)
    require(sum(r['full_keys'] for r in expected.values())==idx['keys']==wave['expected_keys']==plan_manifest['keys']
         and sum(r['sample_keys'] for r in expected.values())==idx['samples']==wave['oracle_sample_keys']
         ==plan_manifest['independent_samples'],'EXACT_WAVE_CARDINALITY')
    template={x['path']:x for x in plan_manifest['files']}
    for slot,a in expected.items():
        j=jobs[slot]; release=releases[slot]
        tag=f'{slot[0]:02}_{slot[1]}'
        actual={k:release[k] for k in ('path','bytes','sha256')}
        annual=j['release_template']['batch_plan']
        require(m.path_of(actual).parent==CTL and m.path_of(annual)==pp/f'bucket{tag}_plan.json'
             and template[annual['path']]==annual and j['job_id']==tag
             and (j['expected_keys'],j['expected_key_sha256'],j['oracle_anchor_count'],j['oracle_anchor_sha256'])
                 ==(a['full_keys'],a['full_sha'],a['sample_keys'],a['sample_sha'])
             and release['keys']==j['expected_keys'] and j['route']=='D74_BASE_A92' and j['overlay_keys']==0,
             'EXACT_PER_YEAR_RELEASE_AND_AXIS')
    return index_ref,idx,jobs,production,pp/'wave_plan.json'

def connect(m,production,plan,jobs):
    m.HERE=HERE
    m.A104=production
    m.PLAN=plan.parent
    m.SLOTS=tuple(sorted(jobs,key=lambda s:(s[1],s[0])))
    def checked(c,p,h):
        ref,idx,rows,active_production,active_plan=load_policy(c,m,p,h)
        require(active_production==production and active_plan==plan and rows==jobs,'UNCHANGED_ONE_ADOPTED_WAVE')
        return ref,idx,rows
    m.open_root=checked
    return m

def main():
    for env in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS'):
        os.environ[env]='2'
    require(len(sys.argv) in (4,5),'wave_handoff.py --drain INDEX SHA or --annual INDEX SHA SLOT')
    mode,raw,digest=sys.argv[1:4]
    p=Path(raw)
    m=original()
    _,idx,jobs,producer,plan=load_policy(m.Controls(),m,p,digest)
    connect(m,producer,plan,jobs)
    if mode=='--annual' and len(sys.argv)==5:
        choices={m.tag(s):s for s in m.SLOTS}
        require(sys.argv[4] in choices,'EXACT_APPROVED_ANNUAL_SCOPE')
        return m.run_one(p,digest,choices[sys.argv[4]])
    require(mode=='--drain' and len(sys.argv)==4,'EXACT_DRAIN_MODE')
    ret=0
    for slot in m.SLOTS:
        folder,_=m.expected_paths(idx['archive'],slot)
        if (folder/'comparison_ticket.json').is_file():
            c=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--annual',raw,digest,m.tag(slot)])
            ret|=int(c.returncode!=0)
    return ret

if __name__=='__main__':
    raise SystemExit(main())
