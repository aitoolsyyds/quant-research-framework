"""Public artificial regression of the registered-seed and candidate boundaries."""
from datetime import date,datetime,timedelta,timezone
from fractions import Fraction
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
from pathlib import Path
import json,math,os,resource,sys

from fixed_bridge import calculate

H=Path(__file__).resolve().parent
N=H.parent
def pinned(folder,name,manifest_sha):
    p=N/folder
    b=(p/'delivery_manifest.json').read_bytes()
    assert sha256(b).hexdigest()==manifest_sha
    m=json.loads(b)
    data=m['files'] if 'files' in m else m['members']
    if isinstance(data,dict): pin=data[name]
    else: pin=next(x for x in data if x.get('relative_path')==name)
    path=p/name
    raw=path.read_bytes()
    assert (len(raw),sha256(raw).hexdigest())==(pin['bytes'],pin['sha256'])
    spec=spec_from_file_location('_c96_'+path.stem,path)
    mod=module_from_spec(spec);sys.modules[spec.name]=mod
    exec(compile(raw,str(path),'exec'),vars(mod));return mod

b56=pinned('B_PRICE265真实拼接修复_v56','price_native.py','731244de182473bbfaf91db3838b515fd603ab4bbecba75dc9f1779cda34d46d')
c83=pinned('C_PRICE265返回证书隔离修复_v83','candidate.py','e71660e7f86a2165e201d7050c069f561a95d67547d02701f885b3afd601b7d6')
api=b56.NativeAPI(b56.FIXTURE)
fx=c83.Candidate()
native=8181
stamp=lambda d:datetime.combine(d,datetime.min.time(),tzinfo=timezone.utc).replace(hour=21).isoformat()
def synthetic(start,count):
    first=date.fromisoformat(start); days=[]
    for i in range(count*2+10):
        d=first+timedelta(days=i)
        if d.weekday()<5:days.append(d)
        if len(days)==count+1:break
    cal=[]; obs={}; op={}
    for i,d in enumerate(days[:-1]):
        price=float(50+i+((i*3)%7)/4)
        cal.append(dict(date=d.isoformat(),close_at=stamp(d),ready_at=stamp(days[i+1])))
        vals=dict(close=price,open=price-.25,high=price+.5,low=price-.5,volume=500.+i,
                  closeadj=price*1.125,closeunadj=price*.875)
        obs[d]=dict(security_id=f'SHARADAR:{native}',date=d.isoformat(),present=True,origin=b56.FIXTURE,
                    actual_published_at=None,actual_available_at=None,field_issue_mask=0,
                    assumed_available_at=stamp(days[i+1]),values=vals,quality=dict.fromkeys(vals,True),
                    observed_null=[],locator=f'SYNTHETIC_A61:P:0:{i}:{i}')
        op[native,d,i]=vals['open']
    q=dict(period_id=cal[-1]['date'],observation_endpoint=cal[-1]['date'],
           signal_at=cal[-1]['ready_at'],output_ids=[f'SHARADAR:{native}'])
    return cal,obs,op,q

prov=dict(origin=b56.FIXTURE,snapshot='B54_FIXTURE_C96_BOUNDARIES',calendar_id='B54_FIXTURE_C96_SESSION',
          open_projection_sha='0'*64,base_supply_sha='1'*64)
def ema(prices):
    v=[Fraction.from_float(p) for p in prices]
    ans=sum(v[:30],Fraction(0))/30
    for v0 in v[30:]:ans+=Fraction(2,31)*(v0-ans)
    return float(ans)
def match(a,b):return math.isclose(a,b,abs_tol=1e-12,rel_tol=1e-10)
print('C96_PUBLIC_START',os.getpid(),flush=True)
cal,obs,op,q=synthetic('2018-01-02',76)
start=cal[0]['date']; names=['TALIB::EMA','TALIB::RSI']
fixed=calculate(api,native,{start:cal},obs,op,prov,q,names)
assert fixed[0]['seed_identity']['seed_date']==start
assert match(fixed[0]['raw'],ema([x['values']['close'] for x in obs.values()])) and fixed[1]['status']=='FINITE'
def omit(indices):
    missing={date.fromisoformat(cal[i]['date']) for i in indices}
    return {d:v for d,v in obs.items() if d not in missing},{k:v for k,v in op.items() if k[1] not in missing}
s,o=omit([0,1,2])
gap=calculate(api,native,{start:cal},s,o,prov,q,names)
assert all(x['raw'] is None and 'KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET' in x['reason_codes'] for x in gap)
s0,o0=omit([38])
mid=calculate(api,native,{start:cal},s0,o0,prov,q,names)
assert all(x['raw'] is None and 'KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET' in x['reason_codes'] for x in mid)
def candidate(status,rows,open_rows):
    evidence=c83.HistoryBoundary(native,start,min(rows).isoformat(),status,'ARTIFICIAL:C96_HISTORY')
    p=fx.prepare(native,cal,rows,open_rows,provenance=prov,history=evidence)
    binding=fx.bind(p,[q],schedule_profile=c83.EVENT,sources=names)
    return fx.calculate(p,binding)
m=candidate(c83.BOUND,s,o)
assert m[0]['seed_identity']['seed_date']==min(s).isoformat()
assert match(m[0]['raw'],ema([x['values']['close'] for x in s.values()]))
assert all(x['status']=='HELD' and x['reason_codes']==['UNKNOWN_EARLIER_NATIVE_PREFIX']
           for x in candidate(c83.UNKNOWN,s,o))
assert all(x['raw'] is None for x in candidate(c83.BOUND,s0,o0))
stcc,stco,stcp,stcq=synthetic('1997-12-31',70)
stc=calculate(api,native,{'1997-12-31':stcc},stco,stcp,prov,stcq,['TALIB::STC'])[0]
assert stc['seed_identity']['seed_date']=='1997-12-31' and stc['raw'] is not None and stc['certificate'] is not None
badstart=date(1997,12,31)
sts=calculate(api,native,{'1997-12-31':stcc},{d:v for d,v in stco.items() if d!=badstart},
              {k:v for k,v in stcp.items() if k[1]!=badstart},prov,stcq,['TALIB::STC'])[0]
assert sts['raw'] is None and 'KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET' in sts['reason_codes']
result=dict(pid=os.getpid(),fixed_ema=fixed[0]['raw'],conditional_ema=m[0]['raw'],stc=stc['raw'],
    cases=['fixed exact EMA and RSI availability','missing fixed beginning','internal gap no reset',
           'conditional proven beginning exact EMA','unknown prior held','conditional interior gap no reset',
           'STC registered aligned seed/certificate','STC missing registered seed no fallback'],
    actual_cache_reads=0,old_real_factor_reads=0,real_effect_calls=0,peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
(H/'artificial_result.json').write_text(json.dumps(result,indent=2)+'\n')
print(result,flush=True)
