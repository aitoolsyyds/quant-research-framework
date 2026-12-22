"""Independent80 API QA. Public/synthetic only, compact path counters, no old real trace."""
from pathlib import Path
from dataclasses import asdict
from copy import deepcopy
from collections import Counter
from fractions import Fraction as F
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
import os,sys,json,hashlib,importlib.util,time,resource,types,argparse
for key in ['OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS']:os.environ[key]='2'
sys.dont_write_bytecode=True
ROOT=Path(__file__).resolve().parent;BASE=ROOT.parent;PROJECT=ROOT.parents[3];B=BASE/'B_递归原生80统一接入_v30'
parser=argparse.ArgumentParser();parser.add_argument('--output-dir');args=parser.parse_args();OUT=Path(args.output_dir).resolve()if args.output_dir else ROOT
if OUT!=ROOT:OUT.mkdir(parents=True,exist_ok=False)
FORBIDDEN={'dependency_windows.json','incident_command_excerpt.txt','read_scope_incident.json'};io=Counter()
def allowed(p):
    if p.name in FORBIDDEN or p.suffix in {'.parquet','.csv','.gz','.npz','.npy','.zip','.tar','.duckdb'}or 'runs'in p.parts or 'real_results'in p.parts:raise RuntimeError('FORBIDDEN_SCOPE_BEFORE_OPEN:'+str(p))
def audit(e,a):
    if e!='open'or not isinstance(a[0],(str,bytes,os.PathLike)):return
    p=Path(os.fsdecode(a[0])).resolve();w=bool(a[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT))
    if w:
        if not p.is_relative_to(OUT):raise RuntimeError('OWN_OUTPUT_ONLY:'+str(p))
    elif p.is_relative_to(PROJECT)and not p.is_relative_to(PROJECT/'.venv-qlib'):allowed(p)
    if p.is_relative_to(BASE):io[str(p),w]+=1
sys.addaudithook(audit)
def pin(p):
    p=p.resolve();allowed(p);v=p.read_bytes();return dict(path=str(p),bytes=len(v),sha256=hashlib.sha256(v).hexdigest())
def load(name,p):
    allowed(p.resolve());s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
assert pin(B/'delivery_manifest.json')['sha256']=='6fea59b2fc2b9903e1ca9a4cc52bbd8a5309e42f09c6cb9274a8a526fbf7e577'
assert pin(B/'api.py')['sha256']=='56632de716d3590b08b1910fb3e9c7bbba1b728d94b2a917412ec82ce9189bd1'
api=load('_D41_FINAL_B30',B/'api.py')
from fixtures import recursive,native
checks=[];literals=[];calls_log=[]
def check(n,x):
    if not x:raise AssertionError(n)
    checks.append(n)
def bykey(rows):return{(r.source_id,r.security_id,r.period_id,r.component_id):asdict(r)for r in rows}
def invoke(qs,packet):
    lanes={q['lane']for q in qs};pack={k:packet[k]for k in lanes};header={k:dict(origin='ARTIFICIAL',dto='B28_DECLARED_PREFIX_RECURSIVE'if k=='RECURSIVE77'else'D39_NATIVE_MONTHLY_FULL_REFERENCE')for k in lanes};before=api.canon(pack);path=sys.path[:];aliases={k:sys.modules.get(k)for k in api.ALIASES};bytecode=sys.dont_write_bytecode;loaders=[]
    rows,receipt=api.calculate_supplied(qs,lane='NEW80',context_headers=header,load_payload=lambda:(loaders.append(1)or pack))
    check('one loader '+str(len(calls_log)),loaders==[1]and receipt['loader_calls']==1)
    check('input immutable '+str(len(calls_log)),api.canon(pack)==before)
    check('module/path/bytecode restored '+str(len(calls_log)),sys.path==path and sys.dont_write_bytecode==bytecode and all(sys.modules.get(k)is v for k,v in aliases.items()))
    calls_log.append(dict(sources=[q['component_request']['source_id']for q in qs],rows=len(rows),states=dict(Counter(r.value_status for r in rows))))
    return rows,receipt

def main():
    start=time.monotonic();R=api.Registry();rec=recursive();nat=native();packet=dict(RECURSIVE77=rec,NATIVE3=nat);qs=[R.request(sid)for sid in R.data['records']]
    # Independently reconstruct actual disjoint union from frozen registry source IDs, not exact_source_set's self-report.
    groups={}
    for folder,d in [('B21_210',api.Registry210().data),('B22_39',api.Registry39().data),('B27_135',api.Registry135().data),('B29_63',api.Registry63().data),('B30_80',R.data)]:
        groups[folder]=set(d['records'])
    union=set()
    for folder,ids in groups.items():check('disjoint source block '+folder,not union&ids);union|=ids
    ctl=PROJECT/'因子研究与量化选股/中控/新中控接手_2026-12-01';coverage=json.loads((ctl/'当前533计算验收覆盖_v54.json').read_text());all533={r['source_id']for r in coverage['records']};scope=json.loads((ctl/'阶段6复用接口527范围核对与余项_v1.json').read_text());exact={sid for group in scope['exact_supported_source_ids'].values()for sid in group};skip={'JKP-EXT251:eqpo_gr1a','JKP-EXT251:eqpo_gr3a','JKP153:age','JKP153:cop_at','JKP153:cop_atl1','JKP153:niq_at_chg1'}
    check('exact527 plus skip6 equals original533',len(union)==527 and union==exact and all533-union==skip and not union&skip and len(all533)==533)
    print(json.dumps(dict(stage='D41_START_ACTUAL80',PID=os.getpid(),input_rows=len(rec['context']['rows'])+len(nat['monthly'])+len(nat['daily']))),flush=True)
    rows,receipt=invoke(qs,packet);wire=[asdict(r)for r in rows];check('all80 actual sources',set(r.source_id for r in rows)==set(R.data['records'])and Counter(q['lane']for q in qs)=={'RECURSIVE77':77,'NATIVE3':3})
    want=set()
    for q in qs:
        sid=q['component_request']['source_id'];d=R.data['records'][sid]
        schedules=rec['context']['schedules']if q['lane']=='RECURSIVE77'else nat['schedules']
        for s in schedules:
            for p in s['output_ids'if q['lane']=='RECURSIVE77'else'output_members']:
                for c in d['components']:want.add((sid,p,s['period_id']if q['lane']=='RECURSIVE77'else s['month'].replace('-',''),c))
    check('complete independent key census',set(bykey(rows))==want and len(rows)==len(want)==receipt['actual_keys']==receipt['expected_keys'])
    check('hash and prepared relations',receipt['original_input_logical_sha256']==hashlib.sha256(api.canon(packet).encode()).hexdigest()and all(receipt['prepared_lane_sha256'][k]==hashlib.sha256(api.canon(v).encode()).hexdigest()for k,v in packet.items()))
    check('shared native context full reference',receipt['native_shared_context']and receipt['native_tail_cache_months']==121)
    actual={}
    for sid,z in receipt['component_diagnostics'].items():
        d=R.data['records'][sid]
        for r in z['rows']:
            c=r['component_id']if d['lane']=='RECURSIVE77'else d['components'][0];actual[sid,r['security_id'],r['period_id'],c]=r
    for f in rows:
        r=actual[f.source_id,f.security_id,f.period_id,f.component_id];d=R.data['records'][f.source_id];q=R.request(f.source_id)['component_request'];a=r['raw']if d['lane']=='RECURSIVE77'else r['raw_value'];state={'VALID':'FINITE','NULL':'SOURCE_NULL','HELD':'HELD'}[r['status']]if d['lane']=='RECURSIVE77'else r['value_status'];unit=r['unit']if d['lane']=='RECURSIVE77'else r['unit_basis'];kind=d['kinds'][f.component_id]
        check('raw/type/state '+f.evidence_ref,f.raw_value==a and f.value_status==state and f.value_kind==kind and (a is None or type(f.raw_value)is(int if kind=='integer'else float)))
        check('clock/unit/period '+f.evidence_ref,f.signal_available_at==r['signal_available_at']and f.latest_input_available_at==r['latest_input_available_at']and f.unit_basis==unit and f.period_convention=='YYYYMM'and f.direction is None)
        sv=q['source_version'];check('version/params/hash '+f.evidence_ref,f.original_definition_version==(sv if type(sv)is str else api.canon(sv))and f.project_definition_version==q['project_version']and f.parameter_hash==hashlib.sha256(api.canon(q.get('parameters',{})).encode()).hexdigest()and f.input_manifest_hash==receipt['original_input_logical_sha256'])
        if d['lane']=='RECURSIVE77':check('seed identity/no reset '+f.evidence_ref,r['seed_identity']['seed_index']==rec['seed']['indices'][f.security_id]and r['seed_identity_sha256']==hashlib.sha256(api.canon(r['seed_identity']).encode()).hexdigest())
    # Fraction recurrence from independently selected raw bars and supplied seed, not component/kernel reuse.
    for p in rec['context']['ids']:
        seed=rec['seed']['indices'][p]
        for s in rec['context']['schedules']:
            xs=[F.from_float(next(r for r in rec['context']['rows']if r['security_id']==p and r['index']==i)['fields']['close']['value'])for i in range(seed,s['index']+1)]
            ema=sum(xs[:30])/30
            for x in xs[30:]:ema+=(x-ema)*F(2,31)
            gain=sum(max(xs[i]-xs[i-1],F(0))for i in range(1,15))/14;loss=sum(max(xs[i-1]-xs[i],F(0))for i in range(1,15))/14
            for i in range(15,len(xs)):
                change=xs[i]-xs[i-1];gain=(gain*13+max(change,F(0)))/14;loss=(loss*13+max(-change,F(0)))/14
            for sid,ans in [('TALIB::EMA',ema),('TALIB::RSI',100*gain/(gain+loss)if gain+loss else F(50))]:
                f=next(r for r in rows if r.source_id==sid and r.security_id==p and r.period_id==s['period_id']);check('independent prefix literal '+sid+p+s['period_id'],f.value_status=='FINITE'and abs(f.raw_value-float(ans))<=1e-12+1e-10*abs(float(ans)));literals.append(dict(source=sid,security=p,period=s['period_id'],seed=seed,exact=str(ans),actual=f.raw_value))
    for f in rows:
        if f.source_id.endswith(':FirmAge'):
            m=f.period_id[:4]+'-'+f.period_id[4:];ans=None if f.security_id=='ARTIFICIAL:5'else nat['synthetic_observed_prefix_before_201001'][f.security_id]+sum(r['security_id']==f.security_id and r['month']<=m for r in nat['monthly']);check('native age literal '+f.security_id+f.period_id,f.raw_value==ans and f.value_kind=='integer');literals.append(dict(source=f.source_id,security=f.security_id,period=f.period_id,expected=ans,actual=f.raw_value))
        if f.source_id.endswith(':FirmAgeMom')and f.security_id=='ARTIFICIAL:1':
            t=int(f.period_id[:4])*12+int(f.period_id[4:])-1;prod=F(1)
            for j in range(1,6):
                m='%04d-%02d'%((t-j)//12,(t-j)%12+1);prod*=1+F.from_float(next(r for r in nat['monthly']if r['security_id']==f.security_id and r['month']==m)['monthly_price_index_return_last_observed'])
            check('native FAM literal '+f.period_id,abs(f.raw_value-float(prod-1))<=1e-12+1e-10*abs(float(prod-1)));literals.append(dict(source=f.source_id,period=f.period_id,exact=str(prod-1),actual=f.raw_value))
        if f.source_id.endswith(':BetaTailRisk')and f.security_id in ['ARTIFICIAL:1','ARTIFICIAL:2']:
            ans=.5 if f.security_id.endswith(':1')else-.25;check('native Beta literal '+f.security_id+f.period_id,f.raw_value==ans);literals.append(dict(source=f.source_id,security=f.security_id,period=f.period_id,expected=ans,actual=f.raw_value))
    tail=receipt['component_diagnostics']['OSAP:2026.10:BetaTailRisk']['diagnostics'][0]['detail']['tail_months']
    with localcontext()as dc:
        dc.prec=110;dc.rounding=ROUND_HALF_EVEN
        for p,z in tail.items():
            i=(int(p[:4])-2010)*12+int(p[5:])-1;ans=Decimal(2).ln()*Decimal(i%4+2)/2;check('full monthly tail literal '+p,z['population_rows']==25 and len(z['census'])==25 and z['n']==2 and abs(Decimal(z['value'])-ans)<Decimal('1e-95'))
    def subset_native(d):
        d=deepcopy(d)
        for s in d['schedules']:s['output_members']=['ARTIFICIAL:1']
        return d
    # required unknown prefix cannot be silently reset to later valid observations.
    p=rec['context']['ids'][0]
    for state,expect in [('UNKNOWN','HELD'),('SOURCE_NULL','SOURCE_NULL')]:
        d=deepcopy(rec);next(r for r in d['context']['rows']if r['security_id']==p and r['index']==20)['fields']['close'].update(state=state,value=None);rr,_=invoke([R.request('TALIB::EMA')],dict(RECURSIVE77=d));check('unknown/null prefix no reset '+state,all(f.raw_value is None and f.value_status==expect for f in rr if f.security_id==p)and all(f.value_status=='FINITE'for f in rr if f.security_id!=p))
    # Last120 retained rows, then validpair exclusion:48->72 and49->71.
    for n in [48,49]:
        d=subset_native(nat);d['schedules']=d['schedules'][-1:];history=sorted([r for r in d['monthly']if r['security_id']=='ARTIFICIAL:1'],key=lambda r:r['month'])[-120:]
        for r in history[:n]:r['monthly_return_status']=2;r['monthly_price_index_return_last_observed']=None
        rr,rc=invoke([R.request('OSAP:2026.10:BetaTailRisk')],dict(NATIVE3=d));det=rc['component_diagnostics']['OSAP:2026.10:BetaTailRisk']['diagnostics'][0]['detail']['beta'];check('120 then pairdrop '+str(n),det['window_observed_rows']==120 and det['pairs']==120-n and rr[0].value_status==('FINITE'if n==48 else'SOURCE_NULL'))
    d=subset_native(nat)
    for r in d['monthly']:
        if r['security_id']=='ARTIFICIAL:1':r['monthly_price_index_return_last_observed']=0.
    rr,_=invoke([R.request('OSAP:2026.10:BetaTailRisk')],dict(NATIVE3=d));check('legitimate float0 notNULL',all(f.raw_value==0. and type(f.raw_value)is float and f.value_status=='FINITE'for f in rr))
    # Explicit warmup produces typed integer None (not0); source's actual zero if present is retained.
    d=deepcopy(rec);s=d['context']['schedules'][0];s['index']=7;s['period_id']=d['context']['calendar'][7]['date'][:7].replace('-','');s['signal_at']=d['context']['calendar'][7]['ready_at'];d['context']['schedules']=[s]
    rr,_=invoke([R.request('TALIB::HT_TRENDMODE')],dict(RECURSIVE77=d));check('integer warmup None preserved',all(f.raw_value is None and f.value_kind=='integer'and f.value_status=='SOURCE_NULL'for f in rr))
    integer_zero=sum(f.raw_value==0 and type(f.raw_value)is int and f.value_status=='FINITE'for f in rows)
    check('true integer0 actual or explicit warmup distinct',integer_zero>0)
    # Parameter/source/seed metadata tamper denied before loader; inherited deepcopies remain independent.
    for sid,key,value in [('TALIB::EMA','parameters',{'optInTimePeriod':31}),('TALIB::EMA','seed_policy','RESET_AFTER_MISSING'),('OSAP:2026.10:FirmAge','source_version','unbound')]:
        q=R.request(sid);q['component_request'][key]=value;ll=[]
        try:api.calculate_80_supplied([q],context_headers={},load_payload=lambda:ll.append(1))
        except ValueError:check('tamper loader0 '+sid+key,ll==[])
        else:raise AssertionError('tamper accepted')
    for getter,sid in [(api.Registry135,'TALIB::SMA'),(api.Registry63,'TALIB::CDLENGULFING')]:
        reg=getter();old=deepcopy(reg.data);q=reg.request(sid);q['component_request'].setdefault('parameters',{})['D41']=1;q['components'].append('WRONG');check('B29 nested deepcopy preserved '+sid,reg.data==old and'D41'not in reg.request(sid)['component_request'].get('parameters',{}))
    # Few old447 representatives; no full suite. Cross module/DTO order must restore whole FeatureRows.
    with api.isolated():
        cf=load('_D41_CANDLE_PUBLIC_FIXTURE',BASE/'C_蜡烛61共享上下文_v41/fixtures.py');hf=load('_D41_HISTORY_PUBLIC_FIXTURE',BASE/'D_历史截面均秩与RD两项共享上下文_v38/artificial_fixtures.py')
    cand=cf.packet(dict(open=[62.,64.,59.],close=[63.,60.,65.],high=[66.,66.,67.],low=[58.,58.,57.]));hist=hf.fixture('RD');hist['schedules']=hist['schedules'][-1:];hist['schedules'][0]['output_members']=['ARTIFICIAL:6'];oldqs=[api.Registry63().request(s)for s in ['TALIB::CDLENGULFING','OSAP:2026.10:RDAbility']]
    oldrows,_=api.calculate_supplied(oldqs,lane='NEW63',context_headers={'CANDLE61':dict(origin='ARTIFICIAL',dto='C41_DAILY_OHLC_CANDLES'),'HISTORICAL_CS2':dict(origin='ARTIFICIAL',dto='D38_ARY_HISTORICAL_REFERENCE_COHORTS')},load_payload=lambda:dict(CANDLE61=cand,HISTORICAL_CS2=hist));check('old63 integer and Decimal maintained',len(oldrows)==2 and next(x for x in oldrows if x.source_id.endswith('CDLENGULFING')).raw_value==100 and type(next(x for x in oldrows if x.source_id.endswith('RDAbility')).raw_value)is Decimal)
    selected=[R.request('TALIB::EMA'),R.request('OSAP:2026.10:FirmAge')];before={k:v for k,v in bykey(rows).items()if k[0]in['TALIB::EMA','OSAP:2026.10:FirmAge']};saved={k:sys.modules.get(k)for k in api.ALIASES};sent={k:types.ModuleType(k)for k in api.ALIASES};paths=sys.path[:];oldbyte=sys.dont_write_bytecode;sys.modules.update(sent)
    try:
        for order in [selected,list(reversed(selected))]:
            sys.dont_write_bytecode=False;rr,_=invoke(order,packet);check('mixed order/bytecode exact',bykey(rr)==before and sys.dont_write_bytecode is False)
        check('ambient aliases restored',all(sys.modules.get(k)is v for k,v in sent.items())and sys.path==paths)
    finally:
        sys.dont_write_bytecode=oldbyte
        for k,v in saved.items():
            if v is None:sys.modules.pop(k,None)
            else:sys.modules[k]=v
        sys.path[:]=paths
    pre=json.loads((ROOT/'active_preflight.json').read_text());check('frozen header unchanged',pin(B/'api.py')==pre['api']and pin(B/'delivery_manifest.json')==pre['manifest'])
    result=dict(status='INDEPENDENT_ARTIFICIAL_NEW80_API_READY_WAIT_CONTROLLER',checks=len(checks),sources=80,rows=len(rows),states=dict(Counter(r.value_status for r in rows)),kinds=dict(Counter(r.value_kind for r in rows)),literal_records=len(literals),tail_literal_months=len(tail),integer_finite_zeros=integer_zero,old447_full_replays=0,old_representative_sources=2,source_union=527,skipped6=sorted(skip),PID=os.getpid(),actual_exit=0,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,REAL_paid_oldvalue_trace_dependencywindows_incident_Beta_reads=0,new_math_count=0,effects=0)
    # Compact evidence: all FeatureRows once; no duplicated full certificate/tailproof packet or per-open logs.
    artifacts={'result.json':result,'checks.json':checks,'features_ARTIFICIAL.json':wire,'independent_literals.json':literals,'source_coverage.json':dict(groups={k:sorted(v)for k,v in groups.items()},union=sorted(union),skip6=sorted(skip),per_source={sid:dict(rows=sum(r.source_id==sid for r in rows),components=R.data['records'][sid]['components'],lane=R.data['records'][sid]['lane'])for sid in R.data['records']}),'call_receipts.json':calls_log,'interface_bindings.json':{k:v for k,v in receipt.items()if k!='component_diagnostics'},'open_audit.json':[dict(path=p,writing=w,count=n)for(p,w),n in io.items()]}
    for name,value in artifacts.items():(OUT/name).write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str)+'\n')
    print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
