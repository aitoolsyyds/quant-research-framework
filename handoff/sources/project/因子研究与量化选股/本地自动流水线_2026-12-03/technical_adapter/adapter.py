"""Reuse already accepted PRICE qualification and bounded reference outputs."""
import argparse
from collections import Counter
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import re
import sys

HERE=Path(__file__).resolve().parent
PROJECT=HERE.parents[1]
CTL=PROJECT/'中控/新中控接手_2026-12-01'
NUM=PROJECT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
CONTRACT=HERE.parent/'IMPLEMENTATION_CONTRACT.json'
STAGE='calculation_correctness_only'
QUAL=CTL/'C136全日资格4024日采用索引_v1.json'
PRICE=CTL/'C133_B139_B143技术265六日两桶恢复整批中控限定验收_v1.json'
CATALOG=NUM/'C_技术265六日两桶校准入口准备_v125/readset.json'
F94=NUM/'C_PRICE188桶00恢复演算_v94'
F95=NUM/'C_PRICE188其余63桶实际演算_v95'
F94_RECEIPT=CTL/'C94技术188首完整桶中控独立验收_v1.json'
F95_RECEIPT=CTL/'C95技术188全日完整池中控独立验收_v1.json'
C100=NUM/'C_递归77双路读取入口修复_v100/current_progress.json'
C140=NUM/'C_技术265列式有界对照入口_v140/CODE_READY.json'
C96=NUM/'C_技术77递归完整池准备_v96/delivery_manifest.json'
C135=NUM/'C_技术265全历史可执行与存储估算_v135/delivery_manifest.json'
ROOTS={
 QUAL:'0f951c8fc67124b1dd9e6b8717ee7d645c7856f46c58b2d8577e2e659fe61bfd',
 PRICE:'6d4b89f04d22c96cab030077b11c22e044d5fcf63dd7c3620f3a813783451a81',
 CATALOG:'2f607ebe12412ed2e4240faf5228d61489003893026bb2daf4ea32fa0c8ad5d0',
 F94_RECEIPT:'618082b4bb64af1de80eb27970c79000fcff49d6e94b4bd218d6dc3498f2a6c2',
 F95_RECEIPT:'51d9b2e1087f4995a1930c5dbfabc6e0d9e40f3778a65380ae3882f22b671277',
 F94/'delivery_manifest.json':'3a1e5499021f39e337fe3e281b6b932af28235205174115f48c160f25f055c40',
 F95/'delivery_manifest.json':'ca0db4e08c79970fcbe308b6901b0aac3f8351398de3e2224486acbe87ae41a6',
 C100:'ca1a98cd59eacb3f8e50f499465278876003929875f8616b482a0958ebc4c908',
 C140:'cbdde73c3459c323b9ec184c22b8d1f7592320d7dcbcdfafa8e7105bf73722c4',
 C96:'a945d652eb6a1528e183bbaef207698f16570e2647afb456814bd0a8fa0019a8',
 C135:'7c2ec58d176dfecd019bbe676e7b2eceb3992efdbd825a18971dd1be8c74665e'}
C133_DIR=NUM/'C_技术265两桶断点恢复准备_v133/real_fixed_reference_recovery_v1'
QUAL_DIR=NUM/'C_技术265全期日资格入口准备_v136'
TASKS={
 'qualification':('PRICE265-QUAL', [QUAL], [QUAL_DIR/'real_daily_qualification_2020_v1',
                                           QUAL_DIR/'real_daily_qualification_remaining15_v1']),
 'six-day':('PRICE265', [PRICE,CATALOG], [C133_DIR]),
 'finite-day':('PRICE188', [F94_RECEIPT,F95_RECEIPT], [F94/'delivery_manifest.json',F95/'delivery_manifest.json']),
}
IDS={k:'technical-reuse-'+k for k in TASKS}
SMALL=4<<20
CONTROL_BUDGET=16<<20
HEX=re.compile('[a-f0-9]{64}')


def require(ok,message):
    if not ok:
        raise ValueError(message)


def wire(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


class Reader:
    def __init__(self):
        self.ledger={}
        self.bound_bytes=0

    def path(self,ref,directory=PROJECT):
        p=Path(ref['path'])
        require(p.is_absolute() and p.resolve()==p and p.is_relative_to(directory)
                and p.name!='dependency_windows.json' and type(ref['bytes']) is int and ref['bytes']>=0
                and p.is_file() and p.stat().st_size==ref['bytes'] and HEX.fullmatch(ref['sha256']) is not None,
                'ARTIFACT_STAT_OR_SCOPE '+p.name)
        return p

    def read(self,ref,*,directory=PROJECT,payload=False):
        p=self.path(ref,directory)
        cap=128<<10 if payload else SMALL
        require(p not in self.ledger and ref['bytes']<=cap and self.bound_bytes+ref['bytes']<=CONTROL_BUDGET
                and (payload or p.suffix in ('.json','.exit','.py')),
                'BOUNDED_CONTROL_OR_SAMPLE '+p.name)
        with p.open('rb') as f:
            b=f.read(ref['bytes']+1)
        require(len(b)==ref['bytes'] and sha256(b).hexdigest()==ref['sha256'],'CONTENT_PIN '+p.name)
        self.ledger[p]=ref
        self.bound_bytes+=len(b)
        return b

    def obj(self,ref,**opts):
        x=json.loads(self.read(ref,**opts))
        require(isinstance(x,dict),'OBJECT_CONTROL')
        return x

    def root(self,path):
        return self.obj(dict(path=str(path),bytes=path.stat().st_size,sha256=ROOTS[path]))

    def output_pin(self,ref):
        require(Path(ref['path']) in self.ledger,'ARTIFACT_NOT_CHECKED')
        return {k:ref[k] for k in ('path','sha256')}


def verify_qualification(r):
    a=r.root(QUAL)
    require(a['status']=='ACCEPTED_COMPLETE_MODELED_XNAS_DAILY_QUALIFICATION_CENSUS'
            and a['effects'] is False and a['strictPIT'] is False and a['factor_values_computed_by_this_step']==0
            and a['candidate_axis']==21052 and a['actual_available_at'] is a['actual_published_at'] is None,
            'QUALIFICATION_SCOPE_OR_STAGE')
    require(set(a['years'])=={str(y) for y in range(2010,2026)},'MISSING_QUALIFICATION_YEAR')
    counts=Counter()
    appointments=[]
    observed_years=0
    known=['ELIGIBLE','EXCLUDED','UNKNOWN']
    for year,y in sorted(a['years'].items()):
        root_check=r.obj(y['root_verification'],directory=CTL)
        require(root_check.get('status','').startswith('PASS') or root_check.get('status','').startswith('ACCEPTED'),
                'QUALIFICATION_INDEPENDENT_YEAR_RECEIPT')
        commit=r.obj(y['commit'],directory=QUAL_DIR)
        require(commit['index']==y['index'] and commit['array']==y['array'] and commit['year']==year,
                'QUALIFICATION_YEAR_COMMIT_BINDING')
        r.path(y['array'],QUAL_DIR)
        index=r.obj(y['index'],directory=QUAL_DIR)
        apps=index['appointments']
        records=index['dates']
        observed_years+=len(apps)
        require(index['static_axis_hashes']==a['static_axis_hashes'] and len(apps)==len(records)==y['observations']
                and [j['decision_session'] for j in apps]==[v['date'] for v in records]
                and all(j['observation_session'].startswith(year+'-') for j in apps),'QUALIFICATION_YEAR_AXIS')
        tally=Counter()
        for j,rec in zip(apps,records,strict=True):
            z=rec['counts']
            require(set(z)<=set(known) and sum(z.values())==21052
                    and j['actual_published_at'] is j['actual_available_at'] is None and j['strict_known_at_proven'] is False,
                    'QUALIFICATION_POSITION_OR_CLOCK')
            tally.update(z)
        require(tally==y['counts']==commit['counts'] and y['component_keys']==tally['ELIGIBLE']*316,
                'QUALIFICATION_YEAR_COUNT')
        appointments.extend(apps)
        counts.update(tally)
    require(observed_years==4024 and [j['observation_session'] for j in appointments]==
            sorted({j['observation_session'] for j in appointments}) and appointments[-1]['decision_session']=='2026-01-02'
            and sum(counts.values())==84713248 and counts==a['counts'] and
            counts['ELIGIBLE']*316==a['technical_component_keys']==3243359220,'EXACT_QUALIFICATION_GLOBAL_CENSUS')
    artifacts=[]
    for batch in a['batches']:
        rb=r.obj(batch['ready'],directory=QUAL_DIR)
        require(rb['full_axis_complete'] is False and rb['effects'] is False and rb['price_calls']==0,
                'QUALIFICATION_BATCH_METADATA')
        artifacts.append(r.output_pin(batch['ready']))
    require({str(Path(x['path']).parent) for x in artifacts}=={str(x) for x in TASKS['qualification'][2]},
            'EXACT_QUALIFICATION_OUTPUT_OWNERSHIP')
    return (dict(period=['2010-01-04','2025-12-31'],kind='output_qualification',observations=4024),
            dict(counts | {'candidate_positions':84713248,'calculation_denominator':3243359220,'formula_values':0}),
            artifacts,['三态资格与已验提交控制重读，归档数组逐件核尺寸。', '时钟是下一会话收盘模型，实际发布未知。', '本次不重算资格或使用它截断预热。'])


def sample_wire(r,ref,source_map):
    body=r.read(ref,directory=C133_DIR,payload=True)
    with gzip.GzipFile(fileobj=io.BytesIO(body)) as f:
        raw=f.read((16<<20)+1)
    require(len(raw)<=16<<20,'SAMPLE_INFLATION_LIMIT')
    compact=json.loads(raw)
    require(compact['codec']=='C125_ORDERED_ATOM_RUNS_V1','EXACT_ACCEPTED_WIRE')
    atoms=compact['atoms']
    require(all(isinstance(a,str) for a in atoms) and len(set(atoms))==len(atoms),'SAMPLE_ATOM_DICTIONARY')
    canonical=sha256()
    keys=set()
    for row in compact['rows']:
        ordered=[]
        for start,length in row['dependency_locators']:
            require(type(start) is type(length) is int and 0<=start<start+length<=len(atoms),'SAMPLE_ORDERED_LOCATOR')
            ordered.extend(atoms[start:start+length])
        row['dependency_locators']=ordered
        k=(row['period_id'],row['security_id'],row['source_id'],row['component_id'])
        s=source_map[row['source_id']]
        require(k not in keys and row['native_security_id']==194668 and row['security_id']=='SHARADAR:194668'
                and row['source_version']==s['source_version'] and row['project_version']==s['project_version']
                and row['component_id'] in s['components'] and row['parameters']==s['parameters']
                and row['origin']=='REAL' and row['actual_available_at'] is row['actual_published_at'] is None,
                'SAMPLE_IDENTITY_AND_VERSIONS')
        keys.add(k)
        canonical.update(wire(row)+b'\n')
    require(len(keys)==ref['keys']==948 and canonical.hexdigest()==ref['canonical_sha256'],
            'C133_PINNED_SAMPLE_FULL_WIRE')
    return len(keys)


def verify_six_day(r):
    a=r.root(PRICE)
    catalog=r.root(CATALOG)
    d=r.obj(a['producer_delivery_manifest'])
    require(a['status']=='ACCEPTED_COMPLETE_SIX_DATE_TWO_BUCKET_FIXED_REFERENCE_RECOVERY'
            and (a['sources'],a['components'],a['keys'],a['independent_prespecified_cases'])==(265,316,162108,72)
            and a['producer_exit']==d['real_exit']==0 and a['full_history'] is a['effects'] is a['native_first_enabled'] is False,
            'C133_ACCEPTANCE_SCOPE')
    for number,ref in zip((35,44),a['bucket_acceptances'],strict=True):
        q=r.obj(ref,directory=CTL)
        require(q['bucket']==number and q['samples']==36 and q['native_exit']==0 and
                q['status'].startswith('ACCEPTED_'),'C133_INDEPENDENT_RECEIPT')
    ready_ref=d['linked_producer']['ready']
    ready=r.obj(ready_ref,directory=C133_DIR)
    require(ready['keys']==162108 and ready['source_reads']==ready['native_first_rows']==0 and ready['effects'] is False
            and int(r.read(d['members']['native.exit']).strip())==0,'C133_PRODUCER_TERMINAL')
    count=0
    sample=None
    old=NUM/'C_技术265六日固定参考边界修复_v127/real_reference_v1/bucket_35'
    for y,ref in zip((35,44),ready['commits'],strict=True):
        p=C133_DIR/f'bucket_{y}'
        require(Path(ref['path'])==p/'COMMIT.json','C133_EXACT_BUCKET')
        commit=r.obj(ref,directory=p)
        require(commit['keys']=={35:91008,44:71100}[y] and sum(commit['states'].values())==commit['keys']
                and sum(x['keys'] for x in commit['files'])==commit['keys'],'C133_KEYS_OR_STATE')
        count+=commit['keys']
        paths=set()
        for f in commit['files']:
            producer=Path(f['path']).parent
            require(producer==p or y==35 and producer==old,'C133_RESULT_DIRECTORY')
            loc=r.path(f,producer)
            require(loc not in paths,'C133_DUPLICATE_OUTPUT')
            paths.add(loc)
            if y==44 and loc.name=='194668.native.json.gz':
                sample=f
    require(sample is not None and sample['bytes']==100492 and count==162108,'C133_SAMPLE_SCOPE')
    n=sample_wire(r,sample,{x['source_id']:x for x in catalog['sources']})
    return (dict(kind='fixed_reference',observations=6,buckets=[35,44],sources=265,components=316),
            dict(committed_keys=count,prior_independent_cases=72,representative_wire_keys=n,representative_bytes=sample['bytes']),
            [r.output_pin(ready_ref)],['固定种子六日对照。', '复核历史独立验收与一个原包规范记录，未重算任一数值。'])


def verify_finite(r):
    a,b=r.root(F94_RECEIPT),r.root(F95_RECEIPT)
    require((a['keys'],b['keys'],b['combined_with_C94_single_endpoint_keys'])==(8360,532950,541310)
            and a['sources']==b['sources']==188 and a['components']==b['components']==209 and a['native_exit']==0
            and a['efficacy'] is b['efficacy'] is b['allhistory_or_all527_complete'] is False
            and a['status'].startswith('PASS_') and b['status'].startswith('PASS_'),'FINITE_ENDPOINT_ADOPTION')
    manifests=[]
    for base in (F94,F95):
        m=base/'delivery_manifest.json'
        doc=r.root(m)
        manifests.append(r.output_pin(r.ledger[m]))
        for name,ref in doc['files'].items():
            p=base/name
            require(ref.get('path',str(p))==str(p),'FINITE_MEMBER_PATH')
            r.path(dict(ref,path=str(p)), base)
    require(set(doc['bucket_manifests'])=={str(i) for i in range(1,64)},'FINITE_BUCKET_AXIS')
    for i,ref in doc['bucket_manifests'].items():
        base=F95/'buckets'/f'bucket_{int(i):02}'
        require(Path(ref['path'])==base/'delivery_manifest.json','FINITE_BUCKET_COMMIT')
        shard=r.obj(ref,directory=base)
        require(shard['status']=='COMPLETE_MATCH','FINITE_BUCKET_NOT_COMPLETE')
        for name,f in shard['files'].items():
            r.path(dict(f,path=str(base/name)),base)
    return (dict(kind='finite_reference',observation='2020-12-31',sources=188,components=209),
            dict(committed_keys=541310,targets=2590,buckets=64,prior_independent_SMA_cases=2590),
            manifests,['仅覆盖一个端点，既有逐桶文件清单与历史独立验收。', '没有重读行情、重复计算或复验所有算式。'])


def check_scope(scope, task_identity):
    r=Reader()
    verifier={'qualification':verify_qualification,'six-day':verify_six_day,'finite-day':verify_finite}[scope]
    part,counters,artifacts,limits=verifier(r)
    return dict(schema_version=1,task_id=IDS[scope],task_identity=task_identity,status='passed',complete=True,
        scope=part,observed=dict(counts=counters,versions={'adapter':'technical-reuse-v1','stage':STAGE},
             pins=list(r.ledger.values()), bounded_total_read_bytes=r.bound_bytes),
        comparison=dict(mode='exact',passed=True,kind='artifact identity, scope and accepted comparison evidence'),
        limitations=limits,artifacts=artifacts,stage=STAGE,efficacy_authorized=False)


def plan():
    python=Path(sys.executable).resolve()
    adapter=Path(__file__).resolve()
    interpreter=sha256(python.read_bytes()).hexdigest()
    code=sha256(adapter.read_bytes()).hexdigest()
    scope=sha256(CONTRACT.read_bytes()).hexdigest()
    argv=[str(python),'-B','-u',str(adapter)]
    tasks=[]
    for name,(family,controls,outputs) in TASKS.items():
        inputs={str(p):ROOTS[p] for p in controls}
        inputs[str(CONTRACT)]=scope
        tasks.append(dict(id=IDS[name],family=family,dependencies=[] if name=='qualification' else [IDS['qualification']],
            command=[],check_command=[*argv,'check',name],cwd=str(HERE),
            inputs=[dict(path=p,sha256=h) for p,h in inputs.items()],outputs=list(map(str,outputs)),
            resume_policy='reuse_only',resource_class='technical_readback',check_resource_class='technical_readback',
            timeout_seconds=90,max_attempts=1))
    resource=dict(lane='comparison',rss_bytes=1<<30,threads=2,output_bytes=1<<20)
    entry=dict(role='check',argv_prefix=argv,cwd=str(HERE),output_schema='validator_receipt_v1',
               limits={k:v for k,v in resource.items() if k!='lane'}|{'timeout_seconds':90},pins=[dict(path=str(python),sha256=interpreter),dict(path=str(adapter),sha256=code)],
               tail_regex=['check','qualification|six-day|finite-day'],checkpoint_safe=False)
    return dict(schema_version=1,stage=STAGE,efficacy_authorized=False,tasks=tasks,policy_entries=[entry],
                output_roots=[],reuse_roots=sorted({str(Path(p).parent) for t in tasks for p in t['outputs']}),
                resource_classes={'technical_readback':resource})


def inventory():
    r=Reader()
    q=r.root(QUAL)
    c=r.root(C100)
    storage=r.root(C140)
    r.root(C96)
    r.root(C135)
    return dict(stage=STAGE,efficacy_authorized=False,
        scale=dict(observations=q['observations'],eligible=q['counts']['ELIGIBLE'],full_key_denominator=q['technical_component_keys']),
        pending=[dict(id='PRICE265-compute-full-axis',state='blocked',
                      reason='缺按完整资格轴的已注册生产器、批量递归等价证据和年度独立验收。'),
                 dict(id='PRICE77-old-checkpoint',state='paused',provenance='frozen monitor snapshot',
                      producer_committed_keys=c['observed']['keys'],complete_bucket_count=c['state']['COMPLETE_MATCH'],
                      incomplete_bucket_count=c['state']['IN_PROGRESS'],pending_bucket_count=c['state']['PENDING'],
                      reason='旧运行未被本调度器接管，单端点仍有未提交桶。'),
                 dict(id='PRICE265-columnar-real-compare',state='blocked',version=storage['status'],
                      reason='列式入口只有公开合成通过，真实有界对照待采用。')],
        fixed_seed=dict(ordinary='2018-01-02',stc='1997-12-31',native_first_enabled=False),
        limits=['资格只用于输出掩码。', '保持日历、早期结构缺失、前缀和共享参考域。'])


def save_receipt(path,reply):
    require(path.is_absolute() and path.resolve()==path and path.is_relative_to(HERE.parent)
            and path.name.endswith('.json') and path.parent.is_dir(),'SCHEDULER_RECEIPT_PATH')
    draft=path.with_suffix('.json.pending')
    with draft.open('xb') as f:
        f.write(wire(reply)+b'\n')
        f.flush()
        os.fsync(f.fileno())
    os.link(draft,path)
    draft.unlink()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest='action',required=True)
    sub.add_parser('plan')
    sub.add_parser('inventory')
    check=sub.add_parser('check')
    check.add_argument('scope',choices=TASKS)
    check.add_argument('--standalone',action='store_true')
    a=parser.parse_args()
    if a.action=='plan':
        print(wire(plan()).decode())
        return
    if a.action=='inventory':
        print(wire(inventory()).decode())
        return
    identity=os.environ.get('PIPELINE_TASK_IDENTITY','')
    if a.standalone:
        identity=sha256(wire(dict(scope=a.scope,mode='standalone_readback'))).hexdigest()
    else:
        require(os.environ.get('PIPELINE_RUN_MODE')=='reuse' and os.environ.get('PIPELINE_TASK_ID')==IDS[a.scope]
                and HEX.fullmatch(identity) is not None,'EXACT_SCHEDULER_REUSE_IDENTITY')
    receipt=check_scope(a.scope,identity)
    if not a.standalone:
        save_receipt(Path(os.environ['PIPELINE_RECEIPT']),receipt)
    print(wire(receipt).decode())


if __name__=='__main__':
    main()
