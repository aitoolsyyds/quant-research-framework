"""Run the frozen-kernel supply through artificial pools. Independently check representative arithmetic."""
from collections import Counter
from copy import deepcopy
from datetime import timedelta
from fractions import Fraction as F
from pathlib import Path
import gzip
import hashlib
import json
import os
import resource
import sys

H = Path(__file__).resolve().parent
B = H.parent
ROOT = H.parents[3]
CTL = ROOT/'因子研究与量化选股/中控/新中控接手_2026-12-01'
C36 = B/'C_横截面34共享上下文_v36'
C38 = B/'C_横截面时钟缓存修复_v38'
D39 = B/'D_原生月龄与尾部Beta三项共享上下文_v39'
AUDIT = B/'B_正式范围八类最小适配审计_v47'
allowed = {C36/'CODE_READY.json',C36/'code_manifest.json',C36/'exact34_specs.json',
           C38/'component.py', D39/'component.py',
           CTL/'正式样本计算共用规则_v1.json', CTL/'当前计算验收版本.json',
           AUDIT/'family_audit.json',AUDIT/'source_index527.json',
           B/'D_REAL统一计算入口_v46/catalog.json',
           B/'A_FAM_Beta数学与投影预算_v18/math_kernel.py',
           B/'A_完整总体与市场余项_v9/source_qcut.py',
           B/'D_市场共享投影与消费runner_v26/status_policy.py',
           B/'D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/native_policy.py',
           B/'C_A18市场数学与共享投影审查_v1/native_domain_v2_public.py'}
meter = {}
cap = 64*1024**2
total = 0
def guard(event,args):
    global total
    if event!='open' or not isinstance(args[0],(str,os.PathLike)):return
    p=Path(args[0]).resolve()
    if not p.is_relative_to(ROOT) or p.is_relative_to(ROOT/'.venv-qlib') or p.is_relative_to(H):return
    if p.suffix=='.pyc' and not p.exists():return
    if p not in allowed or not p.is_file():raise PermissionError('OUTSIDE_CONTROL_READSET:'+str(p))
    size=p.stat().st_size
    if total+size>cap:raise ValueError('CONTROL_READ_CAP_BEFORE_OPEN')
    total+=size
    count,n=meter.get(str(p),(0,0));meter[str(p)]=(count+1,n+size)
sys.addaudithook(guard)
seen_pins={}
def control(path):
    raw=path.read_bytes()
    seen_pins[str(path)]=dict(bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
    return json.loads(raw)
c36manifest=control(C36/'code_manifest.json')
allowed.update(Path(x['path']).resolve() for x in c36manifest['files'])
specs=control(C36/'exact34_specs.json')
allowed.update(Path(s['binding']['kernel_reuse_refs']['operator']['path']).resolve() for s in specs)
rules=control(CTL/'正式样本计算共用规则_v1.json')
current=control(CTL/'当前计算验收版本.json')
fixed=Path(current['api']);allowed.add(fixed)
assert hashlib.sha256(fixed.read_bytes()).hexdigest()==current['api_sha256']
idx=control(AUDIT/'source_index527.json')
audit=control(AUDIT/'family_audit.json')
catalog=control(B/'D_REAL统一计算入口_v46/catalog.json')['records']
import adapter as a
import fixture as f
sources=set(a.SOURCES)
families={'DYNAMIC34','AGEFAM2'}
exact_index={x['source_id'] for x in idx['rows'] if x['family'] in families}
assert sources==exact_index=={sid for x in audit['families'] if x['family'] in families for sid in x['source_ids']}
assert len(sources)==36 and rules['effect_tests_started'] is False
checks=[]
def ck(name,ok):
    assert ok,name
    checks.append(name)
def reject(name,action,error):
    try:action()
    except ValueError as e:ck(name,error in str(e))
    else:raise AssertionError(name)
def key(r):return r['source_id'],r['period_id'],r['security_id'],r['component_id']
def maprows(rs):return {key(r):r for r in rs}
doc=f.panel()
req=f.requests(doc)
packet=a.digest(doc)
rows, receipt=a.calculate(doc,req,expected_input_sha256=packet)
index=maprows(rows)
expected={(q['source_id'],q['period_id'],pid,c) for q in req for pid in q['security_ids']
          for c in catalog[q['source_id']]['components']}
ck('all 36 source component keys across two periods and new IDs',len(rows)==len(index)==144 and set(index)==expected)
ck('fixed adopted source and project versions in every result',all(
    x['source_version']==catalog[x['source_id']]['source_version'] and
    x['project_version']==catalog[x['source_id']]['effective_project_version'] for x in rows))
ck('artificial output and exact scalar type or explicit null',all(r['origin']=='ARTIFICIAL'
    and r['actual_published_at'] is None and r['actual_available_at'] is None
    and 'score' not in r and 'direction' not in r
    and (type(r['raw_value']) is (int if r['source_id']==a.AGE else float)
         if r['state']=='FINITE' else r['raw_value'] is None) for r in rows))
ck('complete output state distinction', {'FINITE','SOURCE_NULL','HELD'}=={r['state'] for r in rows})
ck('finite outputs use no future clock',all(not r['latest_input_available_at'] or
    a.clock(r['latest_input_available_at'])<=a.clock(r['signal_available_at'])
    for r in rows if r['state']=='FINITE'))

def average_rank(values,pid):
    x=values[pid]
    return F(2*sum(y<x for y in values.values())+sum(y==x for y in values.values())+1,2*len(values))
daily=doc['daily']
drows={(r['security_id'],r['index']):r['fields'] for r in daily['rows']}
literal={}
for t in f.D_POS:
    per=daily['calendar'][t]['period_id']
    pool=daily['pools'][t]['expected_members']
    ratios={p:F.from_float(drows[p,t]['open']['value'])/F.from_float(drows[p,t]['close']['value'])-1
          for p in pool if drows[p,t]['open']['value'] is not None}
    ranks={}
    for k in range(t-4,t+1):
        historical_members=daily['pools'][k]['expected_members']
        for field in ('close','volume'):
            value={p:F.from_float(drows[p,k][field]['value']) for p in historical_members}
            ranks[k,field]={p:average_rank(value,p) for p in historical_members}
    cov={}
    for p in pool:
        pairs=[(ranks[k,'close'][p],ranks[k,'volume'][p]) for k in range(t-4,t+1) if p in ranks[k,'close']]
        if len(pairs)==5:
            xs,ys=zip(*pairs)
            cov[p]=(sum(x*y for x,y in pairs)-sum(xs)*sum(ys)/5)/4
    for p in f.OUT:
        literal['FORMULAIC101:033',per,p,'raw']=average_rank(ratios,p)
        literal['FORMULAIC101:013',per,p,'raw']=-average_rank(cov,p)
        hit=index['FORMULAIC101:013',per,p,'raw']['dependency_evidence']['rank_pools']
        ck('013 captures own input-date pools '+per+p,
           {z['index']:z['members'] for z in hit}=={k:daily['pools'][k]['members'] for k in range(t-4,t+1)})
    if t==f.D_POS[0]:
        ck('013 spans both actual entrant and exit pools',daily['pools'][t-4]['members']!=pool)
        ck('new entrant lacks earlier ranks rather than borrowing endpoint membership',
           f.IDS[-1] not in cov and f.IDS[-1] in pool)
for p in f.OUT:
    for pos,count in zip(f.M_POS, (23,24) if p==f.OUT[0] else (25,26)):
        per=doc['monthly']['calendar'][pos]['period_id']
        literal[a.AGE,per,p,'value']=count
        fraction=F(1,100) if p==f.OUT[0] else F(2,100)
        literal[a.FAM,per,p,'value']=(1+fraction)**5-1
        ck('FAM complete reference before output filter '+per+p,
            index[a.FAM,per,p,'value']['dependency_evidence']['native_detail']['rank_reference_n']==9)
for k,v in literal.items():
    got=index[k]
    if k[0]==a.AGE:ck('literal observed count '+str(k),got['raw_value']==v)
    elif k[0]==a.FAM:ck('literal five simple returns '+str(k),abs(got['raw_value']-float(v))<=2e-15)
    else:ck('literal exact rank '+str(k),F(got['exact_fraction'])==v and got['raw_value']==float(v))
per0,per1=(x['period_id'] for x in doc['monthly']['endpoints'])
for per,n,expect in [(per0,23,None),(per1,24,1.)]:
    row=index[a.MOMVOL,per,f.OUT[0],'raw']
    c=next(x for x in row['dependency_evidence']['used_cells'] if x['field']=='observation_count')
    ck('native MomVol gate literal '+per,c['lower']==c['upper']==n and row['raw_value']==expect)

first=[x for x in req if x['period_id'] in (daily['endpoints'][0]['period_id'],per0)]
def truncate(data):
    copy=deepcopy(data)
    for freq,t in [('daily',f.D_POS[0]),('monthly',f.M_POS[0])]:
        v=copy[freq]
        v['calendar']=v['calendar'][:t+1];v['pools']=v['pools'][:t+1]
        v['rows']=[x for x in v['rows'] if x['index']<=t];v['endpoints']=v['endpoints'][:1]
    copy['observation_census']=[x for x in copy['observation_census'] if x['month']<=per0]
    return copy
small=truncate(doc)
ck('full first two-ID dates unchanged when future rows/pools/census appended',
    maprows(a.calculate(small,first)[0])=={k:r for k,r in index.items() if k[1]in {per0,daily['endpoints'][0]['period_id']}})
def subset(q,p):return dict(q,security_ids=[p])
one=[subset(q,f.OUT[1]) for q in req]
subset_got=maprows(a.calculate(doc,one)[0])
ck('output subset leaves all 72 values and dependency evidence same',
    subset_got=={k:r for k,r in index.items() if k[2]==f.OUT[1]})
shards=[]
for i in range(0,len(req),17):shards+=a.calculate(doc,req[i:i+17],expected_input_sha256=packet)[0]
ck('request blocks full rows and traces equal',shards==rows)
backwards=[dict(q,security_ids=list(reversed(q['security_ids']))) for q in reversed(req)]
ck('output order does not contaminate rank cache',maprows(a.calculate(doc,backwards)[0])==index)
def one_case(data,source,period):
    return a.calculate(data,[dict(source_id=source,period_id=period,security_ids=list(f.OUT))])[0]
bad=deepcopy(doc)
t=f.D_POS[0]-4
original=bad['daily']['pools'][t]
original['members'].remove(f.IDS[-2])
nested=one_case(bad,'FORMULAIC101:013',daily['endpoints'][0]['period_id'])
ck('missing member only from historical node pool holds both outputs',
    all(x['state']=='HELD' and any('INCOMPLETE_OR_UNKNOWN_REFERENCE_POOL:'+str(t)==y for y in x['reasons']) for x in nested))
ck('missing historical rank pool does not hold current 033',
    maprows(one_case(bad,'FORMULAIC101:033',daily['endpoints'][0]['period_id']))==
    {k:r for k,r in index.items() if k[:2]==('FORMULAIC101:033',daily['endpoints'][0]['period_id'])})
late=deepcopy(doc)
late['daily']['pools'][t]['known_at']=(a.clock(late['daily']['calendar'][t]['input_ready_at'])+timedelta(minutes=1)).isoformat()
ck('known by final signal but later than own historical node still held',
    all(x['state']=='HELD' and 'FUTURE_POOL_KNOWLEDGE:'+str(t) in x['reasons']
        for x in one_case(late,'FORMULAIC101:013',daily['endpoints'][0]['period_id'])))
missing=deepcopy(doc)
missing['monthly']['pools'][f.M_POS[1]]['members'].remove(f.IDS[-1])
ck('missing non-output FAM reference member held',all(r['state']=='HELD' for r in one_case(missing,a.FAM,per1)))
changed=deepcopy(doc)
ob=next(x for x in changed['observation_census'] if x['security_id']==f.OUT[0] and x['month']==per1)
ob.update(state='UNKNOWN',age_row=None)
ck('unknown native count cannot be supplied by valid monthly price index',
    one_case(changed,a.AGE,per1)[0]['state']=='HELD' and one_case(changed,a.MOMVOL,per1)[0]['state']=='HELD')
reject('same old input pin cannot approve replaced census state',
       lambda:a.calculate(changed,req[:1],expected_input_sha256=packet),'SUPPLIED_INPUT_HASH_MISMATCH')
reject('caller cannot inject a forged prepared count',
       lambda:a.calculate(dict(doc,prepared_census={'fake':37}),req[:1]),'EXACT_ARTIFICIAL_PACKET_FIELDS')
contradiction=deepcopy(doc)
ob=next(x for x in contradiction['observation_census'] if x['security_id']==f.OUT[0] and x['month']==per1)
ob.update(state='CONFIRMED_NO_OBSERVATION',age_row=None)
reject('prepared price contradicts confirmed missing observation',
       lambda:one_case(contradiction,a.AGE,per1),'CONTRADICTS_CONFIRMED')
reject('REAL origin refused',lambda:a.calculate(dict(doc,origin='REAL'),req[:1]),'ARTIFICIAL_ORIGIN')
reject('duplicate complete key refused',lambda:a.calculate(doc,req[:1]*2),'DUPLICATE_OUTPUT_KEY')
reject('return target outside explicit output schedule refused',
       lambda:a.calculate(doc,[dict(req[0],security_ids=[f.IDS[-1]])]),'EXACT_PERIOD_AND_ELIGIBLE')

def write(name,data):
    with (H/name).open('x',encoding='utf-8') as fh:json.dump(data,fh,ensure_ascii=False,indent=2);fh.write('\n')
def gz(name,data):
    pl=json.dumps(data,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()
    with (H/name).open('xb') as fh:fh.write(gzip.compress(pl,mtime=0))
gz('artificial_fixture.json.gz',doc)
gz('artificial_rows.json.gz',rows)
write('literal_expected.json',[dict(key=list(k),numerator=F(x).numerator,denominator=F(x).denominator)for k,x in literal.items()])
write('scope_and_control_pins.json',dict(relevant_family_audit=[x for x in audit['families'] if x['family'] in families],
    sources=[x for x in idx['rows'] if x['family'] in families],control_pins=seen_pins,
    fixed_api_readback_sha256=current['api_sha256'],raw_scope=receipt))
write('result.json',dict(status='PASS_ARTIFICIAL_MULTIDATE_ONLY',PID=os.getpid(),checks=checks,
    count=len(checks),source_count=36,row_count=len(rows),states=dict(Counter(r['state'] for r in rows)),receipt=receipt,
    logical_project_control_bytes=total,project_control_ledger=meter,
    rss_peak_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    REAL_input_body_opens=0,old_numeric_result_reads=0,efficacy_calls=0))
print(json.dumps(dict(PID=os.getpid(),checks=len(checks),row_count=len(rows),states=dict(Counter(r['state'] for r in rows)),
     control_bytes=total,real_reads=0)))
