import ast,json,math
from datetime import date,datetime,timezone
from types import SimpleNamespace
from copy import deepcopy
import numpy as np
import adapter as a
c=a.load(a.NS2/'context.py','_ns2_source_qa_fixture');N=641563
# Reuse original source-role fixture generator, not technical factor API.
tree=ast.parse((a.NS2/'tests.py').read_text());f=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='raw');ns=dict(N=N,date=date,datetime=datetime,timezone=timezone,MASKS=dict(open=897,high=898,low=900,close=776,closeadj=800,closeunadj=832,volume=784));exec(compile(ast.Module(body=[f],type_ignores=[]),'original_source_role_raw_fixture','exec'),ns);rows=[ns['raw']('2024-05-13',90,0,True),ns['raw']('2024-05-14',91,1)];corpus=[]
for r in rows:corpus.append(dict(namespace=2,native=N,date=r['date'].isoformat(),role='COMMON_INSTRUMENT_FIXED_SNAPSHOT_CONFIRMED',ordinary_ready=True,locator='A61_REAL_NS2:'+':'.join(f'{k}={r[k]}'for k in c.AXES),ordinary_evidence_uris=['ARTIFICIAL_SOURCE_EVIDENCE'],source_carrier_uri='ARTIFICIAL_ROW',quality={f:dict(value_state='SOURCE_NULL'if r[f]is None else'FINITE',purpose_ready=r[f+'_purpose_quality_ready'],domain_ready=r[f+'_domain_ready'])for f in c.FIELDS}))
ctx=c.Context('ARTIFICIAL_NATIVE_SHAPE',corpus,dict(path='/ARTIFICIAL',bytes=0,sha256='a'*64));clipped={str(N):dict(windows=[dict(path='ARTIFICIAL',cache_row_group=0,day_start='2024-05-13',day_end='2024-05-14')])};frames=SimpleNamespace(used={('ARTIFICIAL',0)});a.native_rows(ctx,rows,N,'2024-05-14',frames,clipped)
def reject(fn):
 try:fn()
 except(ValueError,AssertionError):return
 raise AssertionError('EXPECTED_REJECTION')
reject(lambda:a.native_rows(ctx,rows[1:],N,'2024-05-14',frames,clipped));bad=deepcopy(rows);bad[0]['source_namespace_id']=1;reject(lambda:a.native_rows(ctx,bad,N,'2024-05-14',frames,clipped));bad=deepcopy(rows);bad[0]['source_row_id']+=1;reject(lambda:a.native_rows(ctx,bad,N,'2024-05-14',frames,clipped));bad=deepcopy(rows);bad[0]['close']=3;reject(lambda:a.native_rows(ctx,bad,N,'2024-05-14',frames,clipped));reject(lambda:a.native_rows(ctx,rows,N,'2024-05-14',SimpleNamespace(used=set()),clipped));reject(lambda:a.native_rows(ctx,rows+[rows[0]],N,'2024-05-14',frames,clipped))
clockctx=c.Context('REAL',corpus,dict(path='/ARTIFICIAL',bytes=0,sha256='b'*64));clockctx.model_clocks={r['date']:r['assumed_available_at']for r in rows};clockctx.qa(rows,N,'2024-05-14');bad=deepcopy(rows);bad[0]['assumed_available_at']=datetime(2024,5,15,20,tzinfo=timezone.utc);reject(lambda:clockctx.qa(bad,N,'2024-05-14'))
# Tiny original5field arrays: onlyNS2precommon gets unknown7, no0imputation.
cal=[dict(period_id='2024-05-12',input_ready_at='2024-05-13T20:00:00+00:00'),dict(period_id='2024-05-13',input_ready_at='2024-05-14T20:00:00+00:00')];v=np.full((3,2,5),np.nan);s=np.zeros(v.shape,dtype='u1');o=np.full((3,2),-1,dtype='<i8');s[1,1,:]=2;o[1,1]=90;before=[x[0].tobytes()for x in [v,s,o]];a.stamp_unverified({},cal,{641563:1,641950:2},v,s,o);assert before==[x[0].tobytes()for x in [v,s,o]];assert (s[1,0]==7).all()and(s[1,1]==2).all()and(o[1]==[-1,90]).all();assert np.isnan(v).all()
class Original:
 def for_dates(self,cal):return lambda p,t,f:('NS1_OR_REAL_ORIGINAL',t,f)
r=dict(scope=dict(year='2024',last='2024-05-13'),ns2_source_binding={'sha256':'c'*64});market=a.market_class(Original,r,cal)();provider=market.for_dates(cal);assert provider('SHARADAR:641563',0,'close')[1]=='PRE_SNAPSHOT_HISTORY_NOT_VERIFIED';assert provider('SHARADAR:641563',1,'close')==('NS1_OR_REAL_ORIGINAL',1,'close');assert provider('SHARADAR:123',0,'close')==('NS1_OR_REAL_ORIGINAL',0,'close')
for y in ['2024','2025']:
 sources,edits=a.sources(y)
 original=(a.SOURCE/'prepare.py').read_text()
 for name,code in sources.items():
  for edit in reversed([x for x in edits if x['function']==name]):assert code.count(edit['new'])==1;code=code.replace(edit['new'],edit['old'])
  node=next(n for n in ast.parse(original).body if isinstance(n,ast.FunctionDef)and n.name==name);assert code==ast.get_source_segment(original,node)
 own=a.H/'scopes'/y/'bucket_00';builder=(own/'build_expected.py').read_text();assert 'PRE_SNAPSHOT_HISTORY_NOT_VERIFIED'in builder;assert ('CALENDAR_ONLY_ORACLE_ACCESS_FORBIDDEN'in builder)==(y=='2025');assert not(own/'shared_market').exists()
# IndependentOracle earlyrole assertion is tested without importing/running original math.
builder=(a.H/'scopes/2024/bucket_00/build_expected.py').read_text();tree=ast.parse(builder);cls=next(n for n in tree.body if isinstance(n,ast.ClassDef)and n.name=='Oracle');get=next(n for n in cls.body if isinstance(n,ast.FunctionDef)and n.name=='get');assert isinstance(get.body[0],ast.If);tiny=ast.FunctionDef(name='get',args=get.args,body=[get.body[0]],decorator_list=[]);env=dict(calendar=cal);exec(compile(ast.fix_missing_locations(ast.Module(body=[tiny],type_ignores=[])),'original_independent_role_boundary_only','exec'),env);obj=SimpleNamespace(held=set());env['get'](obj,641563,0,'close');assert obj.held=={'PRE_SNAPSHOT_HISTORY_NOT_VERIFIED'};obj=SimpleNamespace(held=set());env['get'](obj,123,0,'close');assert not obj.held
print(json.dumps(dict(status='NS2_ORIGINAL_ROLE_NULL_FIRST_AXIS_HASHCLOCK_AND_NS1_UNCHANGED_FIXTURES_PASSED',real_quote_reads=0,prepare_calls=0,oracle_calls=0,formula_calls=0,effects=False)))
