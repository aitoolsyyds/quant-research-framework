"""History2-specific checkpoint IO and four native worker phases."""
import ast
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal, localcontext
from fractions import Fraction
import gzip
import hashlib
import inspect
import io
import json
import os
from pathlib import Path
import resource
import shutil
import sys

from runtime import HERE, atomic, commit, digest, encoded, fsync_dir, metadata, pin, phase_location, require, write
from typed import pack, unpack
from recovery import copy_object, Retryable
from locators import LocatorSets, LocatorReader, verify_capture_site

PIPE=HERE.parent
CAND=PIPE/'history2_autonomous_adapter_v1'
WIT=PIPE/'validation/history2_snapshot_witness_v1'
LEGACY=PIPE/'cross26_qualification_shortcircuit_candidate'
CREF=PIPE/'validation/history2_reference_v1'
SOURCE=PIPE/'history2_shared_201001_v1/shared'
CANDIDATE_SHA='309c5a680c28be66788e8e39535be3f6eb2d0987b070e070b5161054b069a023'
PLAN_SHA='4d98a5a114699d71a9e87453cce99f1d91441dc2f1f718a301b5db5b73d74010'
FIRST_SHA='d9dbe9e6f9a32f9a7319d4f3eba1a227558b959cf8249c8d7e1f35eddc383d11'
WITNESS_SHA='b9b3bcd9419880b8c3ce540f28f1aa31dcd1784b1e1c7e4a908196575a69abe5'
C_SCOPE_SHA='37142d543148ec91f34f563592ede2a6281b8a0b20442e08805ddaf5ecbaf85c'
CASES=48
NROWS=5190
RD='OSAP:2026.10:RDAbility'
MEAN='OSAP:2026.10:MeanRankRevGrowth'
SOURCE_VERSION='9f053398c4995651d822e90d81526d0644c6f3e5'
D38_WIRE={
    MEAN:('SHARADAR_NASDAQ_ARY_USD_REVENUE_GROWTH_ORDINAL_6M_V21','weightedordinalrank'),
    RD:('SHARADAR_NASDAQ_ARY_USD_SALES_RD_INTENSITY_OLS8_6M_V21','log-sales-growth perlogRDintensity slope'),
}


def fixed(path,sha):
    b=path.read_bytes()
    require(digest(b)==sha,f'FROZEN_CONTROL_DRIFT:{path}')
    return json.loads(b)


def scope(mode):
    if mode=='synthetic':
        return dict(origin='ARTIFICIAL',profile='CHECKPOINT_SIMULATION',max_total_bytes=8<<20,
                    rss_bytes=512<<20,disk_reserve_bytes=1<<20)
    ready=fixed(CAND/'CODE_READY.json',CANDIDATE_SHA)
    dm=fixed(CAND/'delivery_manifest.json',ready['manifest']['sha256'])
    for name in ('adapter.py','entry.py','independent.py'):
        require(pin(CAND/name)==dm['members'][name],f'ADAPTER_CODE_DRIFT:{name}')
    plan=fixed(CAND/'first_month_candidate_plan.json',PLAN_SHA)
    first=fixed(LEGACY/'HISTORY2_FIRST_READSET.json',FIRST_SHA)
    p=plan['prerequisite_inputs']
    old=fixed(Path(p['original_sample_pin']['path']),p['original_sample_pin']['sha256'])
    witness=fixed(WIT/'READY.json',WITNESS_SHA)
    refs=plan['future_phase_protocol']['phases'][0]['sources']
    require(len(refs)==len({x['path'] for x in refs})==711 and sum(p['bytes'] for p in refs)==29746379
            and refs==old['refs'] and first['planned_keys']==NROWS
            and len(first['output_ids'])==2595 and len(old['sample_keys'])==CASES
            and plan['first_month']['original_sample_coordinates']==old['sample_keys']
            and p['output_scope_sha']==old['full_key_sha256'],'EXACT_PREDECLARED_REAL_SCOPE')
    material=[p['owned_manifest'],old['pins']['part_index'],old['pins']['node_index'],*refs,
              dict(path=str(WIT/'READY.json'),**pin(WIT/'READY.json')),witness['outputs']['witnesses.jsonl.gz'],p['original_strict_rows']]
    for r in material:
        path=Path(r['path'])
        require(path.resolve()==path and (path.is_relative_to(SOURCE) or path.is_relative_to(WIT) or r==p['original_strict_rows']),
                'OWNED_SHARED_AND_WITNESS_PATH_ONLY')
    require(len(material)==717 and len({x['path'] for x in material})==717,'EXACT_AUXILIARY_FILES')
    return dict(origin='REAL',profile=plan['candidate_profile'],plan_sha=PLAN_SHA,code_ready_sha=CANDIDATE_SHA,
                snapshots=material,first_task=first,sample=old['sample_keys'],pins=p,old_math=old['selected_math'],
                max_total_bytes=128<<20,rss_bytes=2<<30,disk_reserve_bytes=8<<30,
                comparison=dict(rd_absolute='1e-10',rd_relative='1e-8',basis='frozen D23 tolerance'))


def metrics(root,cfg,point,*,projected_additional=0):
    files={}
    for p in root.rglob('*'):
        if p.is_file():
            st=p.stat()
            files[(st.st_dev,st.st_ino)]=st.st_size
    own_size=sum(files.values())
    ad=root/'ADOPTION.json'
    reuse_size=metadata(ad)['prior_retained_bytes'] if ad.exists() else 0
    size=own_size+reuse_size
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    free=shutil.disk_usage(root).free
    violations=[key for key,ok in (
        ('RSS_LIMIT',rss<=cfg['rss_bytes']),
        ('OWNED_OUTPUT_LIMIT',size+projected_additional<=cfg['max_total_bytes']),
        ('DISK_RESERVE',free-projected_additional>=cfg['disk_reserve_bytes'])) if not ok]
    result=dict(point=point,rss_peak_bytes=rss,owned_bytes=size,free_bytes=free,
                new_owned_bytes=own_size,reused_prior_bytes=reuse_size,
                projected_additional_bytes=projected_additional,violations=violations)
    print(json.dumps(result,sort_keys=True),flush=True)
    require(not violations,'RESOURCE_BOUND:'+','.join(violations))
    return result


def limits(root,cfg):
    result=metrics(root,cfg,'capacity_checkpoint')
    return result['owned_bytes'],result['rss_peak_bytes']


def stream_typed(dst,obj,root,cfg):
    """Bound memory and disk during publication, not after a full JSON allocation."""
    from runtime import fsync_dir
    tmp=dst.with_suffix('.pending')
    base,rss=limits(root,cfg)
    ceiling=cfg['max_total_bytes']-base
    h=hashlib.sha256()
    n=0
    wire=json.JSONEncoder(ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
    buffer=bytearray()
    def flush(f):
        nonlocal n
        if not buffer:
            return
        require(n+len(buffer)<=ceiling,'RESOURCE_BOUND:OWNED_OUTPUT_LIMIT')
        require(shutil.disk_usage(root).free-len(buffer)>=cfg['disk_reserve_bytes'],'RESOURCE_BOUND:DISK_RESERVE')
        f.write(buffer)
        h.update(buffer)
        n+=len(buffer)
        buffer.clear()
    with tmp.open('xb') as f:
        for token in wire.iterencode(pack(obj)):
            buffer.extend(token.encode())
            if len(buffer)>=256<<10:
                flush(f)
        buffer.extend(b'\n')
        flush(f)
        f.flush()
        os.fsync(f.fileno())
    metrics(root,cfg,'after_stream:'+dst.name)
    require(pin(tmp)==dict(bytes=n,sha256=h.hexdigest()),'STREAM_WRITE_DIGEST')
    os.replace(tmp,dst)
    fsync_dir(dst.parent)


class Owned:
    def __init__(self,root):
        self.base=phase_location(root,'input',metadata(root/'input'/'COMMIT.json'))
        self.index=metadata(self.base/'INDEX.json')
        self.refs=self.index['objects']
        self.opened=set()

    def take(self,ref):
        name=ref['path']
        p=self.refs[name]
        require(name not in self.opened and p['pin']==ref,'OWNED_EXACT_SINGLE_OPEN')
        self.opened.add(name)
        path=self.base/p['copy']
        with path.open('rb') as f:
            raw=f.read(ref['bytes']+1)
        require(len(raw)==ref['bytes'] and digest(raw)==ref['sha256'],'OWNED_BODY_DRIFT')
        return raw

    def by_name(self,p):
        return self.take(self.refs[str(p)]['pin'])


def freeze_inputs(root,run):
    cfg=run['config']
    folder=root/'input'
    (folder/'objects').mkdir(exist_ok=True)
    index={}
    ledger=[]
    for i,ref in enumerate(cfg['snapshots']):
        name=f'objects/{i:04d}.blob'
        receipt=copy_object(Path(ref['path']),ref,folder/name)
        st=(folder/name).stat()
        index[ref['path']]=dict(copy=name,pin=ref,copy_stat=[st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns])
        ledger.append(receipt)
        if i%50==0:
            limits(root,cfg)
    require(sum(x['original_bytes'] for x in ledger)==sum(x['bytes'] for x in cfg['snapshots']),'EXACT_READ_LEDGER')
    write(folder/'INDEX.json',dict(objects=index,ledger=ledger,physical_bytes_min=sum(x['observed_physical_bytes'] for x in ledger),
                  physical_bytes_upper=sum(x['physical_bytes_upper'] for x in ledger),
                  recovery_extra_bytes_min=sum(x['extra_bytes_min'] for x in ledger),
                  recovery_extra_bytes_upper=sum(x['extra_bytes_upper'] for x in ledger),phase='OWNED_INPUT_READY',binding=run['binding']))
    commit(root,'input',run['binding'],['INDEX.json'],objects=len(index),original_bytes=sum(x['original_bytes'] for x in ledger))


def load_module(path,name,data,pinref):
    from types import ModuleType
    require(str(path)==pinref['path'] and len(data)==pinref['bytes'] and digest(data)==pinref['sha256'],
            'FROZEN_MATH_PIN')
    m=ModuleType(name)
    m.__file__=str(path)
    exec(compile(data,str(path),'exec'),vars(m))
    return m


def locals_for_real():
    for path in (CAND,CREF):
        sys.path.insert(0,str(path))
    import adapter
    import entry
    frozen=fixed(CREF/'PRESPECIFIED_READY.json',C_SCOPE_SHA)
    path=CREF/'run.py'
    c_run=load_module(path,'_runtime_c_reference_reader',path.read_bytes(),frozen['code']['run.py'])
    return adapter,entry,c_run


def owned_context(root,cfg):
    import numpy as np
    o=Owned(root)
    manifest=json.loads(o.by_name(SOURCE/'manifest.json'))
    parts=json.loads(o.by_name(SOURCE/'part_index.json'))['parts']
    index=json.loads(o.by_name(SOURCE/'node_index.json'))
    with np.load(io.BytesIO(o.take(manifest['members']['nodes.npz'])),allow_pickle=False) as data:
        axes={k:data[k] for k in data.files}
    ref=json.loads(gzip.decompress(o.take(manifest['members']['reference_evidence.json.gz'])))
    require(not ref['no_certified_absence'],'OLD_GLOBAL_COVERAGE_MUST_REMAIN_EMPTY')
    calendar=o.take(manifest['members']['session_calendar.csv.gz'])
    require(len(parts)==177 and len(index['nodes'])==18 and axes['state'].shape==(19,21052)
            and index['output_ids']==cfg['first_task']['output_ids'],'CHECKPOINT_ROSTER_AND_PART_SCOPE')
    adapter,entry,c_run=locals_for_real()
    ready=o.by_name(WIT/'READY.json')
    require(digest(ready)==WITNESS_SHA,'OWNED_WITNESS_READY')
    # Supply the frozen reader only verified owned buffers.
    class LocalWitnessPath:
        def __truediv__(self,name):
            if name=='READY.json':
                return type('ReadOwnedReady',(),{'read_bytes':lambda self:ready})()
            return WIT/'actual_v1'
    proxy=LocalWitnessPath()
    get_book=adapter.clone(adapter.accepted_book,WITNESS=proxy,verified=lambda _p,pinref:o.take(pinref))
    book=get_book()
    return o,manifest,parts,index,axes,ref,calendar,book,entry,c_run


def frozen_roster(service, index, axes, sessions):
    """Reuse the D81 NodeRoster validations with the bound subset cardinality."""
    klass=service.NodeRoster
    raw=inspect.getsource(klass.__init__)
    import textwrap
    raw=textwrap.dedent(raw)
    check='len(items)==69'
    require(raw.count(check)==1 and len(index['nodes'])==18,'EXACT_18_NODE_HOST_BOUNDARY')
    original=klass.__init__
    tree=ast.parse(raw.replace(check,'len(items)==18'))
    env=dict(original.__globals__)
    exec(compile(tree,inspect.getsourcefile(klass.__init__),'exec'),env)
    subset=type('FirstMonthRealRoster',(klass,),{'__init__':env['__init__']})
    dates=[dict(date=x['node']['date_key'],counts=x['census'],
                nodes=[dict(key=k,policy=x['node']['policy'],known_at=x['node']['known_at_model'])])
           for k,x in index['nodes'].items()]
    rr=dict(origin='REAL_NATIVE_PREPARED_QUALIFICATION_ONLY',exact_native_axis_count=21052,
            state_codes=index['state_codes'],reason_codes=index['reason_codes'],dates=dates,
            actual_published_at=None,actual_available_at=None)
    # NodeRoster only iterates the explicitly declared 18 reference nodes. Its
    # delayed output row is retained separately in the shared raster.
    return subset(list(index['nodes'].values()),axes,rr,sessions,'REAL')


def expected(root,cfg):
    o,_,parts,index,axes,ref,calendar,book,entry,c_run=owned_context(root,cfg)
    from oracle import Panel,qualified_notices
    pinref=cfg['old_math']
    refpath=Path(pinref['path'])
    math=load_module(refpath,'_runtime_c24_independent',refpath.read_bytes(),pinref)
    sessions=c_run.select_sessions(calendar)
    panel=Panel(index,axes,qualified_notices(ref['notices'],*sessions),math)
    # Frozen C insertion verifies facts/quality/keys/binding and independent calendar clocks.
    for pid,part in sorted(parts.items()):
        c_run.insert(panel,pid,part,o,sessions)
        limits_stage(root,cfg)
    independent=entry.independent_reference(panel,book,snapshot=book.snapshot,origin='REAL')
    sample=[(s,sid) for _,s,sid,_ in cfg['sample']]
    rows,audit=independent.calculate(cfg['first_task'],sample)
    require(len(rows)==CASES and {row_key(r) for r in rows}==set(map(tuple,cfg['sample'])),'EXACT_EXPECTED_KEYS')
    return rows,audit,len(o.opened)


def limits_stage(root,cfg):
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    require(rss<=cfg['rss_bytes'],'WORKER_RSS_CAP')


def compute(root,cfg):
    import pyarrow as pa
    import pyarrow.parquet as pq
    o,_,parts,index,axes,ref,calendar,book,entry,c_run=owned_context(root,cfg)
    ctor,month,service,legacy,math=entry.producer_runtime(book)
    prep=legacy['prepared_readset']
    pilot=fixed(Path(prep['path']),prep['sha256'])
    reader=service.BoundReader(dict(prepared_bytes=0,control_bytes=16<<20))
    core=service.components(pilot,reader.read)
    sessions=core.d57.calendar(calendar)
    roster=frozen_roster(service,index,axes,sessions)
    provider=ctor(core,roster,sessions,ref['master'],ref['routes'],ref['notices'],input_snapshot=book.snapshot)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    for pid,part in parts.items():
        data=[pq.read_table(pa.BufferReader(o.take(part['files'][k])),use_threads=False)
              for k in ('facts','quality','keys')]
        provider.append_tape(pid,tuple(data),*part['ordinal_range'])
        limits_stage(root,cfg)
    require(len(provider.ordinal_part)==180986,'EXACT_FULL_PROVIDER_ORDINAL_AXIS')
    from adapter import clone
    orchestration=legacy['code']['orchestrator']
    verify_capture_site(Path(orchestration['path']).read_bytes(),orchestration['sha256'])
    loc=LocatorSets()
    math.run=clone(math.run,sorted=loc.capture)
    metrics(root,cfg,'provider_ready_before_math')
    rows,audit=month(cfg['first_task'],provider)
    require(len(rows)==NROWS,'EXACT_PROVIDER_OUTPUT_CARDINALITY')
    metrics(root,cfg,'math_complete_before_evidence_pack')
    del provider,roster,core,math,data
    result=loc.freeze(rows)
    metrics(root,cfg,'evidence_packed_before_serialization')
    return result,audit,len(o.opened)


def row_key(r):
    return (r['period_id'],r['source_id'],r['security_id'],r['signal_available_at'])


def members(root,stage):
    commit_ref=metadata(root/stage/'COMMIT.json')
    base=phase_location(root,stage,commit_ref)
    return {Path(name).name: base/name for name in commit_ref['members']}


def typed_in(p):
    return unpack(json.loads(p.read_bytes()))


def snapshots_from_synthetic(root):
    folder=root/'input'
    t=typed_in(members(root,'input')['fixture.typed.json'])
    require(t['asof'].utcoffset().total_seconds()==0 and t['amount'].as_tuple().sign==1
            and t['ratio']==Fraction(2**16384+1,17) and t['field_null'] is None
            and t['key']==(17,date(2008,12,31),'ARY'),'ARTIFICIAL_INPUT_TYPED_ROUNDTRIP')
    return t


def synthetic(root,stage):
    if stage=='input':
        return dict(fixture=dict(amount=Decimal('-0.000000000000000000'),
                                 ratio=Fraction(2**16384+1,17),field_null=None,
                                 key=(17,date(2008,12,31),'ARY'),
                                 asof=datetime(2010,2,1,21,tzinfo=timezone.utc),
                                 status='UNKNOWN',quality=(0,0),
                                 lexical=['Ticker','ARY','2009-03-01','2008-12-31'],
                                 notice={'model_at':None,'actual_at':None}))
    t=snapshots_from_synthetic(root)
    if stage in ('expected','compute'):
        return dict(fixture=dict(typed=t,status='SOURCE_NULL' if t['field_null'] is None else 'FINITE'))
    a=typed_in(members(root,'expected')['fixture.typed.json'])
    b=typed_in(members(root,'compute')['fixture.typed.json'])
    require(pack(a)==pack(b) and a['typed']==t,'ARTIFICIAL_PHASE_ROUNDTRIP')
    return dict(report=dict(check_pass=True,source_objects_opened=0))


def compare(root,cfg):
    aa=members(root,'expected')
    bb=members(root,'compute')
    source=aa['rows.typed.json']
    payload=source.read_bytes()
    exp_commit=metadata(root/'expected'/'COMMIT.json')
    exp_pin=next(p for k,p in exp_commit['members'].items() if Path(k).name=='rows.typed.json')
    require(dict(bytes=len(payload),sha256=digest(payload))==exp_pin,'EXPECTED_OWNED_ROWS_HASH')
    expected_rows=unpack(json.loads(payload))
    produced=typed_in(bb['rows.typed.json'])
    evidence=LocatorReader(produced)
    actual_rows=produced['rows']
    index={row_key(r):r for r in actual_rows}
    task=cfg['first_task']
    all_keys={(task['period'],s,n,task['clock']) for s in task['source_ids'] for n in task['output_ids']}
    require(len(index)==len(actual_rows)==NROWS and index.keys()==all_keys,'COMPLETE_FIRST_MONTH_KEYSET')
    def aware(v):
        t=datetime.fromisoformat(v) if isinstance(v,str) else v
        require(isinstance(t,datetime) and t.utcoffset() is not None,'SOURCE_CLOCK_REQUIRES_EXPLICIT_ZONE')
        return t
    states=Counter()
    diffs=[]
    for k,r in index.items():
        st=r['value_status']
        val=r['raw_value']
        evidence.index(r)
        require(st in ('FINITE','HELD','SOURCE_NULL','REJECTED') and r['origin']=='REAL'
                and r['actual_published_at'] is r['actual_available_at'] is None
                and r['project_version']==r['base_project_version']+'+'+cfg['profile']
                and (r['base_project_version'],r['unit_basis'])==D38_WIRE[k[1]]
                and r['source_version']==SOURCE_VERSION and r['value_kind']=='decimal80_text'
                and r['context_version']==cfg['profile'] and
                (val is None if st!='FINITE' else isinstance(val,Decimal) and val.is_finite())
                and aware(r['latest_input_available_at'])<=aware(k[3])
                and 'input_locators' not in r,'STRICT_ROW_CONTRACT')
        states[(k[1],st)]+=1
    require(len(expected_rows)==CASES and {row_key(r) for r in expected_rows}==set(map(tuple,cfg['sample'])),
            'PRESERVED_48_COORDINATES')
    own=Owned(root)
    old=json.loads(own.take(cfg['pins']['original_strict_rows']))
    prev={row_key(r):r for r in old}
    transitions=[]
    for exp in expected_rows:
        k=row_key(exp)
        got=index[k]
        require(k in prev and exp['profile']==cfg['profile'] and exp['actual_available_at'] is None
                and exp['actual_published_at'] is None,'STRICT_EXPECTATION_IDENTITY')
        sb=(exp['value_status'],exp['reason'])
        gb=(got['value_status'],got['reason'])
        if sb!=gb:
            diffs.append(dict(key=k,expected=sb,production=gb,kind='STATUS_OR_REASON'))
        elif sb[0]=='FINITE':
            x=exp['expected']
            y=got['raw_value']
            if k[1]==MEAN:
                if Fraction(x)!=Fraction(got['raw_exact_rational_diagnostic']):
                    diffs.append(dict(key=k,kind='RATIONAL_MISMATCH'))
            else:
                with localcontext() as c:
                    c.prec=100
                    threshold=Decimal(cfg['comparison']['rd_absolute'])+Decimal(cfg['comparison']['rd_relative'])*abs(Decimal(x))
                    if abs(Decimal(x)-y)>threshold:
                        diffs.append(dict(key=k,kind='RD_NUMERIC_MISMATCH',expected=x,production=y))
        old_key=(prev[k]['value_status'],prev[k]['reason'])
        if old_key!=sb or old_key!=gb:
            transitions.append(dict(key=k,previous_strict=old_key,new_independent=sb,new_production=gb))
    return dict(check_pass=not diffs,comparison='Strict candidate; 5190 keys and 48 original samples',
                sample_rows=48,rows=NROWS,states=[dict(source=k[0],state=k[1],n=n) for k,n in sorted(states.items())],
                differences=diffs,old_new_status_transitions=transitions,effect_calls=0)


def execute(root,stage,mode,run,fixture):
    import signal
    cfg=run['config']
    base=root/stage
    if fixture in (f'pause-{stage}',):
        print(f'FIXTURE_STOP {stage} {os.getpid()}',flush=True)
        os.kill(os.getpid(),signal.SIGSTOP)
    if mode=='synthetic' and stage=='input':
        data=synthetic(root,stage)
        write(base/'fixture.typed.json',pack(data['fixture']))
        commit(root,stage,run['binding'],['fixture.typed.json'])
        return
    if mode=='real' and stage=='input':
        freeze_inputs(root,run)
        return
    attempt=len(list((base/'attempts').glob('*.json')))
    work=base/f'work_{attempt:02d}'
    work.mkdir()
    if fixture=='transient-compute' and stage=='compute' and attempt==1:
        write(work/'failure_retained.json',dict(status='fixture_transient',pid=os.getpid()))
        raise Retryable('ARTIFICIAL_TRANSIENT_COMPUTE_FAILURE')
    if fixture=='timeout-compute' and stage=='compute' and attempt==1:
        os.kill(os.getpid(),signal.SIGSTOP)
    if fixture=='fail-compute' and stage=='compute':
        write(work/'failure_retained.json',dict(status='fixture_partial_output',pid=os.getpid()))
        raise RuntimeError('ARTIFICIAL_COMPUTE_FAILURE')
    if mode=='synthetic':
        data=synthetic(root,stage)
    elif stage=='expected':
        rows,audit,opened=expected(root,cfg)
        data=dict(rows=rows,audit=audit,resources=dict(owned_objects_opened=opened))
    elif stage=='compute':
        rows,audit,opened=compute(root,cfg)
        data=dict(rows=rows,audit=audit,resources=dict(owned_objects_opened=opened))
    else:
        data=dict(report=compare(root,cfg))
    files=[]
    for name,value in data.items():
        dst=work/f'{name}.typed.json'
        stream_typed(dst,value,root,cfg)
        files.append(str(dst.relative_to(base)))
    if fixture=='exit-after-decode' and stage=='expected' and attempt==1:
        raise Retryable('ARTIFICIAL_OWNED_PARTIAL_EXPECTATION_TRANSIENT')
    _,rss=limits(root,cfg)
    info=dict(rss=rss,source_financial_reads=0)
    if stage=='check':
        info['check_pass']=data['report']['check_pass']
    commit(root,stage,run['binding'],files,**info)
