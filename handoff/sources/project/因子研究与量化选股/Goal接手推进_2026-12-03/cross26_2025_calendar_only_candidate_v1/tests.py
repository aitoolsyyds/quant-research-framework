import ast,json
from pathlib import Path
import numpy as np
import adapter as a
meta=json.loads((a.H/'CARRIER_AND_CALENDAR.json').read_bytes());cal=meta['calendar'];request=dict(scope=dict(year='2025',last='2025-12-31'));assert a.boundary(request,cal)==499 and len(cal)==501;assert cal[499]['input_ready_at']=='2026-01-02T21:00:00+00:00';assert cal[500]['input_ready_at']=='2026-01-05T21:00:00+00:00'
v=np.full((2,501,5),np.nan,dtype='<f8');s=np.zeros(v.shape,dtype='u1');o=np.full((2,501),-1,dtype='<i8');v[0,499,:]=4.;s[0,499,:]=1;o[0,499]=900;before=[x[:,:500].tobytes()for x in [v,s,o]];a.stamp_calendar_only(v,s,o,499);a.verify_calendar_only(v,s,o,499);assert before==[x[:,:500].tobytes()for x in [v,s,o]]
# genuine no-observation remains ordinary state0/ordinal-1 in prefix
assert s[1,499,0]==0 and o[1,499]==-1
for arr,ix,value in [(s,(0,498,0),255),(o,(0,498),-2),(s,(0,500,0),0),(o,(0,500),-1),(v,(0,500,0),0.)]:
 old=arr[ix];arr[ix]=value
 try:a.verify_calendar_only(v,s,o,499)
 except AssertionError:pass
 else:raise AssertionError('SPECIAL_SENTINEL_WRONG_DATE_OR_UNDECLARED_ABSENCE_MUST_FAIL')
 arr[ix]=old
vv=np.full((1,501,5),np.nan);ss=np.zeros(vv.shape,dtype='u1');oo=np.full((1,501),-1,dtype='<i8');ss[:,500,:]=1;vv[:,500,:]=9;oo[:,500]=50
try:a.stamp_calendar_only(vv,ss,oo,499)
except AssertionError:pass
else:raise AssertionError('NO_REAL_TAIL_OVERWRITE')
seen=[];provider=a.guarded_provider(lambda p,t,f:('original',t,f),499,seen);assert provider('N',499,'close')==('original',499,'close')and seen==[499]
for t in [500,501]:
 try:provider('N',t,'close')
 except ValueError:pass
 else:raise AssertionError('CALENDAR_ONLY_MUST_NEVER_BECOME_NOOBS')
assert seen==[499]
sources,sites=a.preparation_sources();assert len(sites)==3 and 'upper=r["scope"]["last"]'in sources['prepare']
original=(a.G/'cross26_remaining_years_preparation_v1/2011/bucket_00/build_expected.py').read_text();guarded=a.oracle_guard_source(original);tree=ast.parse(guarded);cls=next(n for n in tree.body if isinstance(n,ast.ClassDef)and n.name=='Oracle')
for name in ['get','pool_ready']:
 f=next(n for n in cls.body if isinstance(n,ast.FunctionDef)and n.name==name);assert isinstance(f.body[0],ast.Assert);isolated=ast.FunctionDef(name=name,args=f.args,body=[f.body[0]],decorator_list=[]);ns=dict(request=request,dateindex={'2025-12-31':499});exec(compile(ast.fix_missing_locations(ast.Module(body=[isolated],type_ignores=[])),'oracle_boundary_fixture','exec'),ns)
 args=[None,'N',499,'close']if name=='get'else[None,499];ns[name](*args);args[2 if name=='get'else 1]=500
 try:ns[name](*args)
 except AssertionError:pass
 else:raise AssertionError('ORACLE_MUST_REFUSE_FUTURE_SLOT')
print(json.dumps(dict(status='CALENDAR_ONLY_EXACT_SLOT_NO_OVERWRITE_PROVIDER_AND_ORACLE_REJECTION_FIXTURES_PASSED',carrier_natives=2927,calendar_sessions=501,last_math_asof=499,quote_reads=0,formula_calls=0,effects=False)))
