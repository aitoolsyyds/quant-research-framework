"""B29 independent supplied ARTIFICIAL API QA; forbidden scope classified BEFORE opening."""
from pathlib import Path
from copy import deepcopy
from dataclasses import asdict
from decimal import Decimal, localcontext, ROUND_HALF_EVEN
from fractions import Fraction as F
from contextlib import contextmanager
from datetime import datetime,timedelta,timezone
from collections import Counter
import sys,os,json,math,hashlib,importlib.util,types,time,resource,argparse
sys.dont_write_bytecode=True
ROOT=Path(__file__).resolve().parent;BASE=ROOT.parent;PROJECT=ROOT.parents[3]
B=BASE/'B_蜡烛历史63统一接入_v29'
parser=argparse.ArgumentParser();parser.add_argument('--output-dir');args=parser.parse_args()
OUT=Path(args.output_dir).resolve()if args.output_dir else ROOT
if OUT!=ROOT:OUT.mkdir(parents=True,exist_ok=False)
FORBIDDEN={'dependency_windows.json','incident_command_excerpt.txt','read_scope_incident.json'}
reads=set();blocked=[]
def scope(p):
    if p.name in FORBIDDEN or p.suffix in {'.parquet','.csv','.gz','.npz','.npy','.zip','.tar','.duckdb'}or 'runs'in p.parts or 'real_results'in p.parts:
        raise RuntimeError('FORBIDDEN_SCOPE_BEFORE_READ:'+str(p))
def audit(event,a):
    if event!='open'or not isinstance(a[0],(str,bytes,os.PathLike)):return
    p=Path(os.fsdecode(a[0])).resolve()
    if a[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT):
        if not p.is_relative_to(OUT):raise RuntimeError('OWN_QA_ROOT_ONLY:'+str(p))
        return
    if p.is_relative_to(PROJECT)and not p.is_relative_to(PROJECT/'.venv-qlib'):
        scope(p);reads.add(str(p))
sys.addaudithook(audit)
def pin(p):
    p=p.resolve();scope(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def load(name,p):
    scope(p.resolve());sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
manifest=pin(B/'delivery_manifest.json')
assert manifest['sha256']=='b7d5c4d87c9855c40ae3d4f1fe9ce810bdb3c28cc3d98015f65ca8d18458a062'
assert pin(B/'api.py')['sha256']=='f9eca239a7a727bd8b5e23e33c48a79d3b4e9e086d561e4da3b5c661a902d846'
pre=json.loads((B/'delivery_manifest.json').read_text())
# Explicit B29 delivery members, not recursive opens of referenced material.
for f in pre['files']:assert pin(Path(f['path']))==f
api=load('_D40_B29_FINAL',B/'api.py');checks=[];issues=[];runs=[];literals=[]
def check(n,ok):
    if not ok:raise AssertionError(n)
    checks.append(n)
def key(r):return(r['source_id'],r['security_id'],r['period_id'],r['component_id'])
def keyed(rows):return{key(asdict(r)):asdict(r)for r in rows}
def invoke(calls,pack):
    lanes={q['lane']for q in calls};payload={k:pack[k]for k in lanes};headers={k:dict(origin='ARTIFICIAL',dto='C41_DAILY_OHLC_CANDLES'if k=='CANDLE61'else'D38_ARY_HISTORICAL_REFERENCE_COHORTS')for k in lanes};n=[];before=api.canon(payload);path=sys.path[:];aliases={k:sys.modules.get(k)for k in api.ALIASES}
    rows,receipt=api.calculate_supplied(calls,lane='NEW63',context_headers=headers,load_payload=lambda:(n.append(1)or payload))
    check('single loader '+str(len(runs)),n==[1]and receipt['loader_calls']==1)
    check('packet unchanged '+str(len(runs)),api.canon(payload)==before)
    check('aliases/path restored '+str(len(runs)),sys.path==path and all(sys.modules.get(k)is v for k,v in aliases.items()))
    runs.append(dict(sources=[q['component_request']['source_id']for q in calls],rows=len(rows),loader_calls=len(n)))
    return rows,receipt

def main():
    started=time.monotonic();R=api.Registry();calls=[R.request(sid)for sid in R.data['records']]
    cf=load('_D40_CANDLE_SCHEMA_FIXTURE',BASE/'C_蜡烛61共享上下文_v41/fixtures.py');hf=load('_D40_HISTORY_PUBLIC_FIXTURE',BASE/'D_历史截面均秩与RD两项共享上下文_v38/artificial_fixtures.py')
    # Fresh analytic OHLC, different length/namespace/phase/scale from producer's fixture arrays.
    n=112;cols={f:[]for f in ['open','high','low','close']}
    for t in range(n):
        centre=71+t*.0625+math.cos(t*.31)*1.75;o=centre+((t*7)%9-4)/16;cl=centre+((t*5)%11-5)/16
        for f,v in dict(open=o,close=cl,high=max(o,cl)+1+(t%3)/8,low=min(o,cl)-1.25-(t%4)/8).items():cols[f].append(v)
    candle=cf.packet(cols);first=candle['ids'][0];original=deepcopy(candle['rows']);candle['rows']=[];candle['ids']=['ARTIFICIAL:D40C'+str(j)for j in range(4)]
    for j,sid in enumerate(candle['ids']):
        for source in original:
            r=deepcopy(source);r['security_id']=sid
            for f,c in r['fields'].items():c['value']=c['value']*(1+j/8)+j*3;c['locator']='ARTIFICIAL:D40:'+sid+':'+f+':'+str(r['index'])
            candle['rows'].append(r)
    candle['snapshot']='ARTIFICIAL_D40_FRESH_4CLASS_GEOMETRY'
    candle['schedules']=[dict(period_id=candle['calendar'][t]['date'][:7].replace('-',''),index=t,signal_at=candle['calendar'][t]['ready_at'],output_ids=candle['ids'][:])for t in [70,111]]
    history=hf.fixture('RD')
    # New nonconstant native-currency pair rescaling leaves RDI/log-sales-growth slopes intact.
    for s in history['snapshots']:
        for sid,h in s['histories'].items():
            j=int(sid.split(':')[1])
            for f in h['facts']:
                for field in ['revenue','rnd']:f['cells'][field]['value']=str(Decimal(f['cells'][field]['value'])*Decimal(3+j))
                f['locator']+=':D40_RESCALED'
    pack=dict(CANDLE61=candle,HISTORICAL_CS2=history)
    rows,receipt=invoke(calls,pack);wire=[asdict(x)for x in rows]
    check('exact61plus2 selected',len(calls)==63 and Counter(q['lane']for q in calls)=={'CANDLE61':61,'HISTORICAL_CS2':2})
    check('every source actually called',set(r['source_id']for r in wire)==set(R.data['records']))
    expected=set()
    for q in calls:
        rec=R.data['records'][q['component_request']['source_id']];dto=pack[q['lane']]
        for s in dto['schedules']:
            for sid in s['output_ids'if q['lane']=='CANDLE61'else'output_members']:
                for component in rec['components']:expected.add((q['component_request']['source_id'],sid,s['period_id'],component))
    check('full component key census',set(map(key,wire))==expected and len(wire)==len(expected)==receipt['actual_keys']==receipt['expected_keys'])
    check('shared history prepared once',receipt['shared_historical_context']and receipt['shared_memo_counts']['RDcohort']==2)
    check('original and prepared hash independently reconstructed',receipt['original_input_logical_sha256']==hashlib.sha256(api.canon(pack).encode()).hexdigest()and all(receipt['prepared_lane_sha256'][lane]==hashlib.sha256(api.canon(dto).encode()).hexdigest()for lane,dto in pack.items()))
    with api.isolated():
        cm=api.module('_D40_DIRECT_C41',R.data['entries']['CANDLE61']);hm=api.module('_D40_DIRECT_D38',R.data['entries']['HISTORICAL_CS2']);hc=hm.Context(history)
        direct={q['component_request']['source_id']:m.calculate(q['component_request'],c)for q in calls for m,c in [(cm,candle)if q['lane']=='CANDLE61'else(hm,hc)]}
    want={}
    for sid,out in direct.items():
        for rr in out['rows']:
            cid=rr['component_id']if R.data['records'][sid]['lane']=='CANDLE61'else R.data['records'][sid]['components'][0];want[sid,rr['security_id'],rr['period_id'],cid]=rr
    for f in rows:
        rr=want[key(asdict(f))];q=R.request(f.source_id)['component_request']
        if R.data['records'][f.source_id]['lane']=='CANDLE61':
            check('integer0/nullable preserved '+f.evidence_ref,f.raw_value==rr['raw']and(f.raw_value is None or type(f.raw_value)is int)and f.value_kind=='integer'and f.value_status=={'VALID':'FINITE','NULL':'SOURCE_NULL','HELD':'HELD'}[rr['status']])
            check('candle unit '+f.evidence_ref,f.unit_basis==rr['output_unit'])
        else:
            value=None if rr['raw_value']is None else Decimal(rr['raw_value'])
            check('Decimal exact tuple/null/state '+f.evidence_ref,(f.raw_value is None if value is None else type(f.raw_value)is Decimal and f.raw_value.as_tuple()==value.as_tuple())and f.value_status==rr['value_status']and f.value_kind=='decimal')
            check('history unit '+f.evidence_ref,f.unit_basis==rr['unit_basis'])
        sv=q['source_version'];wantver=sv if type(sv)is str else api.canon(sv)
        check('source/project/parameter/hash binding '+f.evidence_ref,f.original_definition_version==wantver and f.project_definition_version==q['project_version']and f.parameter_hash==hashlib.sha256(api.canon(q.get('parameters',{})).encode()).hexdigest()and f.input_manifest_hash==receipt['original_input_logical_sha256'])
        check('clocks/direction/period '+f.evidence_ref,f.signal_available_at==rr['signal_available_at']and f.latest_input_available_at==rr['latest_input_available_at']and f.period_convention=='YYYYMM'and f.direction is None)
    check('component diagnostics retained exact',receipt['component_diagnostics']==direct)
    check('finite candle zero stays zero',any(f.value_kind=='integer'and f.raw_value==0 and f.value_status=='FINITE'for f in rows))
    # Independent hand rank for fresh history: even-ID USDgrowth exponent doubles odd, ties ordered bynumeric ID.
    for f in rows:
        if f.source_id.endswith(':MeanRankRevGrowth'):
            j=int(f.security_id.split(':')[1]);ans=j//2 if j%2==0 else 3+(j+1)//2
            check('literal ordinal '+f.security_id+f.period_id,f.raw_value==Decimal(ans));literals.append(dict(source=f.source_id,key=key(asdict(f)),answer=str(ans),actual=str(f.raw_value)))
        if f.source_id.endswith(':RDAbility')and int(f.security_id.split(':')[1])>=5:
            j=int(f.security_id.split(':')[1]);ans=Decimal(1 if j%2 else 2)
            with localcontext()as dc:dc.prec=80;dc.rounding=ROUND_HALF_EVEN;error=abs(f.raw_value-ans)
            check('literal OLS slope '+f.security_id+f.period_id,error<=Decimal('1e-60'));literals.append(dict(source=f.source_id,key=key(asdict(f)),answer=str(ans),actual=str(f.raw_value)))
    engulf=next(s for s in R.data['records']if s.endswith('CDLENGULFING'));cq=R.request(engulf)
    # Fresh affine reflection of literal engulf bodies, not copied old price arrays.
    for touch,bear,wantval in [(False,False,100),(True,False,80),(False,True,-100)]:
        o=[92.,94.,90. if touch else 89.];cl=[93.,90.,95.];hi=[96.,96.,97.];lo=[88.,88.,87.]
        arr=dict(open=o,close=cl,high=hi,low=lo)
        if bear:arr=dict(open=[184-x for x in o],close=[184-x for x in cl],high=[184-x for x in lo],low=[184-x for x in hi])
        rr,_=invoke([cq],dict(CANDLE61=cf.packet(arr)));check('literal engulf '+str(wantval),len(rr)==1 and type(rr[0].raw_value)is int and rr[0].raw_value==wantval);literals.append(dict(source=engulf,answer=wantval,actual=rr[0].raw_value))
    # local typed null/unknown/unit/time fail only affected class and sampling period.
    for label,delta,expect in [('trueNULL',dict(state='SOURCE_NULL',value=None),'SOURCE_NULL'),('unknown',dict(state='UNKNOWN',value=None),'HELD'),('unit',dict(unit='TOTAL_WEALTH_INDEX'),'HELD'),('future',dict(available_at='2099-01-01T00:00:00Z'),'HELD')]:
        dto=deepcopy(candle);next(r for r in dto['rows']if r['security_id']==candle['ids'][0]and r['index']==111)['fields']['close'].update(delta);rr,_=invoke([cq],dict(CANDLE61=dto));target=next(r for r in rr if r.security_id==candle['ids'][0]and r.period_id==candle['schedules'][-1]['period_id']);check('local candle '+label,target.raw_value is None and target.value_status==expect and all(r.value_status=='FINITE'for r in rr if r.security_id!=target.security_id))
    hq=R.request('OSAP:2026.10:MeanRankRevGrowth');dto=deepcopy(history);dto['snapshots'][-1]['pool']['complete']=False;rr,_=invoke([hq],dict(HISTORICAL_CS2=dto));check('history incomplete pool held',all(r.value_status=='HELD'for r in rr if r.period_id=='202112'))
    dto=deepcopy(history)
    for s in dto['snapshots']:
        for f in s['histories']['ARTIFICIAL:1']['facts']:f['cells']['revenueusd'].update(state='SOURCE_NULL',value=None)
    rr,_=invoke([hq],dict(HISTORICAL_CS2=dto));check('history decimal NULL not0',all(r.raw_value is None and r.value_status=='SOURCE_NULL'and r.value_kind=='decimal'for r in rr if r.security_id=='ARTIFICIAL:1'))
    # Old alias defect was local Registry metadata pollution; fresh calculator still rejected tamper before loader.
    with api.isolated():old=api.module('_D40_OLD_B27',R.data['base_api'])
    oldreg=old.Registry();oq=oldreg.request('TALIB::SMA');oq['component_request']['parameters']['optInTimePeriod']=999
    check('old nested request alias reproduced',oldreg.request('TALIB::SMA')['component_request']['parameters']['optInTimePeriod']==999)
    ll=[]
    try:old.calculate_135_supplied([oq],context_headers={},load_payload=lambda:ll.append(1))
    except ValueError:check('old was not calculation loader bypass',ll==[])
    else:raise AssertionError('old tamper not denied')
    for title,reg,sid in [('135',api.Registry135(),'TALIB::SMA'),('63',R,engulf)]:
        frozen=deepcopy(reg.data);q=reg.request(sid);baseline=deepcopy(q);q['component_request']['parameters']['D40_TAMPER']=1
        if 'roles'in q:q['roles'].clear()
        q['components'].append('ARTIFICIAL_BAD_COMPONENT')
        check('deepcopy nested request and original data '+title,reg.request(sid)==baseline and reg.data==frozen)
        ll=[]
        try:
            if title=='135':api.calculate_supplied([q],lane='FINITE135',context_headers={},load_payload=lambda:ll.append(1))
            else:api.calculate_63_supplied([q],context_headers={},load_payload=lambda:ll.append(1))
        except ValueError:check('tamper loader0 '+title,ll==[])
        else:raise AssertionError('tamper accepted '+title)
    # All63 independent returned requests, not just one nested dict.
    frozen=deepcopy(R.data)
    for sid in R.data['records']:
        q=R.request(sid);q['component_request'].setdefault('parameters',{})['D40']=True;check('each63 request independent '+sid,'D40'not in R.request(sid)['component_request'].get('parameters',{}))
    check('all63 data unchanged',R.data==frozen)
    # Forbidden or unknown scope must be denied before attempted file-body opening.
    for name in list(FORBIDDEN)+['UNCLASSIFIED_D40.json']:
        p=BASE/'C_蜡烛61共享上下文_v41'/name;before=set(reads)
        try:api.checked(dict(path=str(p),bytes=0,sha256='0'*64))
        except ValueError:check('scope denied before read '+name,str(p.resolve())not in reads-before)
        else:raise AssertionError('unclassified read accepted')
    selected=[cq,R.request('OSAP:2026.10:RDAbility')];before=keyed([f for f in rows if f.source_id in [q['component_request']['source_id']for q in selected]])
    saved={k:sys.modules.get(k)for k in api.ALIASES};path=sys.path[:];sent={k:types.ModuleType(k)for k in api.ALIASES};sys.modules.update(sent)
    try:
        for order in [selected,list(reversed(selected)),selected]:
            rr,_=invoke(order,pack);check('mixed order full rows stable '+str(len(runs)),keyed(rr)==before)
        check('ambient alias objects restored',all(sys.modules.get(k)is v for k,v in sent.items())and sys.path==path)
    finally:
        for k,v in saved.items():
            if v is None:sys.modules.pop(k,None)
            else:sys.modules[k]=v
        sys.path[:]=path
    # Three small old384 representatives, never full135/210/39.
    ff=load('_D40_FINITE_SCHEMA',BASE/'C_有限窗口135共享上下文_v39/fixtures.py');finite=ff.fixture(3);fq=api.Registry135().request('TALIB::SMA');header=dict(origin='ARTIFICIAL',input_frequency='daily',scoring_frequency='monthly_sampling_not_monthly_recompute')
    a,_=api.calculate_supplied([fq],lane='FINITE135',context_headers=header,load_payload=lambda:finite)
    with api.isolated():
        sys.path.insert(0,str(BASE/'C_横截面34共享上下文_v36'));csfx=load('_D40_OLD39_FIXTURE',BASE/'C_横截面34共享上下文_v36/artificial_fixtures.py');cs=csfx.fixture(nids=5,nperiods=260)
    q=api.Registry39().request('FORMULAIC101:033');cr,_=api.calculate_supplied([q],lane='CS_RF39',context_headers={'CS_DAILY':dict(origin='ARTIFICIAL',frequency='daily')},load_payload=lambda:{'CS_DAILY':cs});check('old39 daily/version preserved',len(cr)==10 and all(r.period_convention=='YYYY-MM-DD'and type(r.original_definition_version)is str for r in cr))
    reg=api.Registry210();rec=reg.data['records']['OSAP:2026.10:Mom12m'];q=reg.call('OSAP:2026.10:Mom12m',request_id='D40_OLD210',security_id='ARTIFICIAL:M',period_id='202012',signal_at='2021-01-04T21:00:00Z',**{k:rec[k]for k in ['source_version','project_version','input_basis','parameters','roles']})
    monthly=[]
    for mi in range(2019*12,2021*12):
        label='%04d-%02d'%(mi//12,mi%12+1);nxt='%04d-%02d'%((mi+1)//12,(mi+1)%12+1)
        monthly.append(dict(security_id='ARTIFICIAL:M',month=label,origin='ARTIFICIAL',unit='DECIMAL_RETURN',basis='DECIMAL_RETURN',state='VALID',value=((mi%7)-3)/1024,assumed_available_at=nxt+'-01T21:00:00Z',published_at=None,actual_available_at=None,locator='ARTIFICIAL:D40:MONTH:'+label))
    meta=dict(version='RESOLVED_FROM_B21_BELOW',origin='ARTIFICIAL',monthly=dict(unit='DECIMAL_RETURN',basis='DECIMAL_RETURN',frequency='MONTHLY_CALENDAR',origins={'ARTIFICIAL:M':'2019-01'},range=['2019-01','2020-12']))
    # Actual registry version is the B21 supplied contract version, not wrapper registry tag.
    with api.isolated():b21=api.base().base().base().patched21();meta['version']=b21.VERSION
    mr,_=api.calculate_supplied([q],lane='MONTH_FISCAL210',context_meta=meta,load_payload=lambda:dict(monthly_rows=monthly,high52_rows=[],fiscal_facts=[]));product=F(1)
    for m in monthly:
        if '2020-01'<=m['month']<='2020-11':product*=1+F.from_float(m['value'])
    check('old210 monthly literal',len(mr)==1 and mr[0].value_status=='FINITE'and abs(F(mr[0].raw_value)-(product-1))<F(1,10**12));literals.append(dict(source='old210Mom12m',answer=str(product-1),actual=mr[0].raw_value))
    a2,_=api.calculate_supplied([fq],lane='FINITE135',context_headers=header,load_payload=lambda:finite);check('old135 component order restored',keyed(a)==keyed(a2))
    # Frozen input final readback; no referenced dependency-window or incident material followed.
    for f in pre['files']:assert pin(Path(f['path']))==f
    result=dict(status='INDEPENDENT_ARTIFICIAL_NEW63_API_AND_ALIAS_QA_READY_WAIT_CONTROLLER',checks=len(checks),all_new_sources=63,new_rows=len(rows),states=dict(Counter(f.value_status for f in rows)),full_component_comparisons=len(rows),literal_records=len(literals),old384_full_replays=0,old384_representative_sources=3,runs=runs,PID=os.getpid(),seconds=time.monotonic()-started,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,real_paid_oldvalue_trace_dependencywindow_incident_Beta_reads=0,new_math_count=0,effects=0,issues=issues)
    for name,obj in [('result.json',result),('checks.json',checks),('new63_rows_ARTIFICIAL.json',[asdict(x)for x in rows]),('receipt_ARTIFICIAL.json',receipt),('independent_literals.json',literals),('read_audit.json',dict(paths=sorted(reads),scope_check_before_open=True,not_OS_sandbox=True)),('freeze_preflight.json',dict(manifest=manifest,members=pre['files']))]:
        (OUT/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')
    print(json.dumps({k:v for k,v in result.items()if k!='runs'},ensure_ascii=False))
if __name__=='__main__':main()
