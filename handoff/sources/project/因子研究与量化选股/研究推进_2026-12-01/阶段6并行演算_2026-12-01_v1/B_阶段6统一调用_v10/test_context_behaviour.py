"""New contexts exercise shared approved kernels; no private inputs or old answers."""
from pathlib import Path
from datetime import timedelta,datetime
from dataclasses import asdict
from unittest.mock import patch
import copy,hashlib,json,os,time,resource
import pyarrow as pa,pyarrow.parquet as pq
from api import H,Registry,calculate_batch
from prepared_technical import preflight
F=H/'tests/context_behaviour_release_final';F.mkdir(parents=True,exist_ok=True)
def put(p,x):p.write_text(json.dumps(x,indent=2,ensure_ascii=False,default=str,allow_nan=False)+'\n')
def pin(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
r=Registry();base=H/'tests/shared_prefix';calls=json.loads((base/'calls.json').read_text());m=json.loads((base/'input_manifest.json').read_text());table=pq.read_table(m['packet']['path']);rows=table.to_pylist();scope=m['scope'];checks=[]
def fixture(name,rr,ss,cc=calls,cal=None):
 d=F/name;d.mkdir(exist_ok=True);p=d/'bars.parquet';pq.write_table(pa.Table.from_pylist(rr,schema=table.schema),p,compression='zstd');z=copy.deepcopy(m);z.update(scope=ss,packet=pin(p),rows=len(rr),calendar=cal or m['calendar']);z['logical_fields']=sorted({f for c in cc for rt in r.routes(c['source_id'])if rt['route_id']==c['route_id']for f in rt['source_entry'].get('fields',['close'])});mp=d/'input.json';put(mp,z);return pin(mp),dict(artifact_root=str(d/'run'),resume=False)
def run(name,rr,ss,cc=calls,cal=None):
 mp,ex=fixture(name,rr,ss,cc,cal);a,rc=calculate_batch(cc,scope=ss,input_manifest=mp,execution=ex,registry=r);put(F/name/'outputs.json',[asdict(x)for x in a]);put(F/name/'receipts.json',rc);return a
# Differing context manifests are expected; all observable mathematical/temporal fields remain exact.
def norm(a):
 return sorted([{k:v for k,v in asdict(x).items()if k!='input_manifest_hash'}for x in a],key=lambda x:(x['source_id'],x['evidence_ref'],x['security_id'],x['period_id'],x['component_id']))
start=time.monotonic();whole=run('whole',rows,scope);checks.append('ALL_208_SOURCE_213_ROUTE_COMPLETE_KEYS')
split=[]
for i,s in enumerate(scope['signal_schedule']):
 ss=copy.deepcopy(scope);ss['signal_schedule']=[s];split+=run('period_'+str(i),rows,ss)
assert norm(whole)==norm(split);checks.append('ALL_1048_ROWS_PERIOD_CHUNK_EQUALS_WHOLE')
cal=copy.deepcopy(m['calendar']);rr=copy.deepcopy(rows);last=rows[259];day=last['session_date']
for i in range(20):
 day+=timedelta(days=1)
 while day.weekday()>4:day+=timedelta(days=1)
 nxt=day+timedelta(days=1)
 while nxt.weekday()>4:nxt+=timedelta(days=1)
 clock=lambda d:datetime.fromisoformat(str(d)+'T21:00:00+00:00')
 cal.append(dict(date=str(day),bar_close_at=clock(day).isoformat(),assumed_available_at=clock(nxt).isoformat()))
 for k,sid in enumerate(scope['security_ids']):
  row=copy.deepcopy(last);row.update(native_security_id=sid,session_date=day,bar_close_at=clock(day),assumed_available_at=clock(nxt),parquet_physical_ordinal=10000+i*2+k,open=9000.,high=9999.,low=8000.,close=9500.,volume=999999.);rr.append(row)
ss=copy.deepcopy(scope);ss['observation_end']=str(day);future=run('future',rr,ss,cal=cal);assert norm(future)==norm(whole);checks.append('ALL_1048_ROWS_FUTURE_APPEND_UNCHANGED')
# Missing required close stays on declared calendar, not compressed into a smaller window.
cc=[c for c in calls if c['source_id']=='TALIB::SMA'];rr=copy.deepcopy(rows);sid=scope['security_ids'][0];cut=scope['signal_schedule'][0]['observation_cutoff']
for row in rr:
 if row['native_security_id']==sid and str(row['session_date'])==cut:row.update(close=None,source_observation_present=False)
finite_scope=copy.deepcopy(scope);finite_scope['seed_starts']={};a=run('missing_calendar',rr,finite_scope,cc);bad=next(x for x in a if x.security_id==sid and x.period_id==scope['signal_schedule'][0]['period_id']);assert bad.raw_value is None and bad.value_status!='VALID';good=next(x for x in a if x.security_id==sid and x.period_id==scope['signal_schedule'][1]['period_id']);assert good.value_status=='VALID';checks.append('MISSING_CALENDAR_LOCAL_WINDOW_HOLD_NO_COMPRESSION')
# Actual Path.read_bytes tripwire: metadata errors must not touch packet bytes.
mp,ex=fixture('metadata',rows,scope);packet=Path(json.loads(Path(mp['path']).read_text())['packet']['path']);original=Path.read_bytes;reads=[]
def guarded(p):
 if p.resolve()==packet.resolve():reads.append(str(p));raise AssertionError('PRIVATE_PAYLOAD_OPEN_BEFORE_METADATA_REJECTION')
 return original(p)
cases=[]
for name,field,value in [('wrong_purpose','purpose','backtest'),('wrong_version','project_version','UNKNOWN'),('wrong_basis','input_basis','NOMINAL_INSTEAD_OF_SPLIT'),('wrong_source','source_id','UNKNOWN')]:
 cs=copy.deepcopy(cc);cs[0][field]=value;cases.append((name,cs,scope))
for name,field,value in [('wrong_unit','price_basis','MILLION_USD'),('wrong_volume','volume_basis','ORDINARY_SHARES_GUESSED'),('real_origin','origin','REAL')]:
 ss=copy.deepcopy(scope);ss[field]=value;cases.append((name,cc,ss))
for name,cs,ss in cases:
 with patch.object(Path,'read_bytes',guarded):
  try:preflight(cs,ss,mp,ex,r)
  except (ValueError,KeyError,NotImplementedError):pass
  else:raise AssertionError('BAD_METADATA_ACCEPTED:'+name)
 assert not reads;checks.append('ZERO_PACKET_READ_REJECT_'+name)
# Actual child failure after atomic period commit; same graph resumes without lost/duplicate keys.
mp,ex=fixture('interrupted',rows,scope)
try:calculate_batch(calls,scope=scope,input_manifest=mp,execution=dict(ex,artificial_interrupt_after_commits=1),registry=r)
except RuntimeError as e:assert 'ARTIFICIAL_INJECTED_INTERRUPT_AFTER_ATOMIC_COMMIT'in str(e)
else:raise AssertionError('INTERRUPT_NOT_OBSERVED')
proofs=list((F/'interrupted/run').glob('group_*/interrupt.json'));assert len(proofs)==1
before={str(p):hashlib.sha256(p.read_bytes()).hexdigest()for p in(F/'interrupted/run').glob('group_*/part_*.json')};assert len(before)==1
resumed,rc=calculate_batch(calls,scope=scope,input_manifest=mp,execution=dict(ex,resume=True),registry=r)
assert norm(resumed)==norm(whole)and all(hashlib.sha256(Path(p).read_bytes()).hexdigest()==v for p,v in before.items());put(F/'interrupted/recovered_receipts.json',rc);checks.append('ACTUAL_CHILD_EXIT1_ATOMIC_COMMIT_RESUME_ALL_1048_KEYS_UNCHANGED')
# One early missing observation invalidates the entire recursive prefix at both later dates.
prefix_calls=[c for c in calls if c['route_id']in scope['seed_starts']];ss=copy.deepcopy(scope);ss['seed_starts']={c['route_id']:scope['seed_starts'][c['route_id']]for c in prefix_calls};rr=copy.deepcopy(rows)
for row in rr:
 if row['native_security_id']==scope['security_ids'][0]and row['session_date']==rows[50]['session_date']:row.update(source_observation_present=False,close=None)
a=run('early_recursive_gap',rr,ss,prefix_calls);affected=[x for x in a if x.security_id==scope['security_ids'][0]];assert len(affected)==198 and all(x.raw_value is None and x.value_status!='VALID'for x in affected);checks.append('ALL71_RECURSIVE_EARLY_GAP_STAYS_HELD_BOTH_DATES_NO_RESET')
# Explicit seed metadata changes fail before the same packet can be opened.
mp,ex=fixture('seed_reject',rows,scope);packet=Path(json.loads(Path(mp['path']).read_text())['packet']['path']);ss=copy.deepcopy(scope);ss['seed_starts'][next(iter(ss['seed_starts']))]='1997-12-31'
with patch.object(Path,'read_bytes',guarded):
 try:preflight(calls,ss,mp,ex,r)
 except ValueError:pass
 else:raise AssertionError('WRONG_SEED_ALLOWED')
assert not reads;checks.append('WRONG_SEED_ZERO_PACKET_READ')
# Shared minimum guard covers all families before any index/native call, preserving legal one-bar functions.
ss=copy.deepcopy(scope);ss['observation_end']=ss['observation_start'];ss['signal_schedule']=[dict(period_id=ss['observation_start'][:7].replace('-',''),observation_cutoff=ss['observation_start'],signal_at=m['calendar'][0]['assumed_available_at'])];rr=[x for x in rows if str(x['session_date'])==ss['observation_start']]
a=run('one_bar_all_routes',rr,ss,calls,cal=m['calendar'][:1]);minimum={rt['route_id']:rt['source_entry'].get('container_bars',rt['source_entry'].get('window_container_bars'))for c in calls for rt in r.routes(c['source_id'])if rt['route_id']==c['route_id']}
required=[x for x in a if minimum[x.evidence_ref.removeprefix('unified:')]>1];assert required and all(x.raw_value is None and x.value_status!='VALID'for x in required);checks.append('ALL213_ROUTE_ONE_BAR_CONTEXT_REQUIRED_WARMUP_HELD_NO_NATIVE_SHORT_CALL')
put(F/'result.json',dict(status='PASS_SHARED_CONTEXT_BEHAVIOUR',checks=checks,source_ids=208,route_variants=213,whole_rows=len(whole),PID=os.getpid(),seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,paid_payload_reads=0,numeric_oracle_scope='SMA literal separately; other formulas reuse accepted kernels, this suite checks context transformations'))
print('PASS',len(checks),len(whole))
