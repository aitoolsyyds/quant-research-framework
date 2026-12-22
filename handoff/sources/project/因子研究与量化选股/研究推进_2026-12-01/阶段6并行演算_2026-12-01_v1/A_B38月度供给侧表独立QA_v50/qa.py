from pathlib import Path
import os,sys,json,hashlib,importlib.util,io,gzip,csv,math,resource,time,copy
from collections import Counter
from datetime import datetime
from types import SimpleNamespace
import pyarrow as pa
import pyarrow.parquet as pq
pa.set_cpu_count(2);pa.set_io_thread_count(2)
H=Path(__file__).resolve().parent;B=H.parent/'B_动态月度两项供给侧表_v38'
ledger=[];checks=Counter();issues=[];cache={};schemas={};start=time.time()
def write(n,o): (H/n).write_text(json.dumps(o,ensure_ascii=False,indent=2,default=str)+'\n')
def sha(b):return hashlib.sha256(b).hexdigest()
def control(n):
 b=(B/n).read_bytes();ledger.append(dict(path=str(B/n),bytes=len(b),category='metadata',sha256=sha(b)));return b
def norm(x):
 if isinstance(x,datetime):return x.isoformat(timespec='seconds')
 if isinstance(x,(list,tuple)):return [norm(v) for v in x]
 if isinstance(x,dict):return {k:norm(v) for k,v in x.items()}
 return x
def check(ok,name,detail=None):
 checks[name]+=1
 if not ok and len(issues)<100:issues.append(dict(check=name,detail=norm(detail)))
def reject(fn,name):
 try:fn()
 except (ValueError,KeyError):check(True,name);return
 check(False,name)
manifest_raw=control('delivery_manifest.json');assert sha(manifest_raw)=='19e1b7a5df9c73061f5b0df046ce6ba4faa5144144934a949f7f322ebdc95713'
manifest=json.loads(manifest_raw);write('manifest_shape.json',list(manifest))
pins=json.loads(control('input_checkpoint_manifest.json'))['files']
supplypins=json.loads(control('supply_manifest.json'))['artifacts']
readplan=pins+[dict(relative_path=k,**v) for k,v in supplypins.items()]
assert sum(p['bytes'] for p in readplan)<32*2**20
write('read_plan.json',dict(numeric_files=readplan,numeric_bytes=sum(p['bytes'] for p in readplan),numeric_cap=32*2**20,source_original_reads=0))
code=control('sidecar_reader.py');spec=importlib.util.spec_from_file_location('a50_b38_pinned',B/'sidecar_reader.py');reader=importlib.util.module_from_spec(spec);exec(compile(code,str(B/'sidecar_reader.py'),'exec'),reader.__dict__)
# Fresh public fixtures: no production values or factor kernel.
ctx=dict(native_axis=['ART:A'],calendar=[dict(period_id='200001',input_ready_at='2000-02-01T21:00:00+00:00')],schedule=dict(period_id='200001'),source_refs=[],security_index_pin={'fixture':True})
row=dict(native_id='ART:A',month_index=0,period_id='200001',price_value=None,price_state='KNOWN_DOMAIN_INVALID',price_callback_clock=ctx['calendar'][0]['input_ready_at'],price_source_ordinal=-1,volume_value=0.0,volume_state='VALID',volume_callback_clock='2000-01-31T21:00:00+00:00',volume_record_present=True,volume_known=True,volume_status='VALID_STRICT_MONTH',volume_locator_month='2000-01',volume_raw_dependency_clock='2000-01-31T21:00:00+00:00')
cnt=dict(native_id='ART:A',observed_count_lower=0,observed_count_upper=None,lower_callback_clock=ctx['calendar'][0]['input_ready_at'],lower_source_ordinal=None,upper_source_min_date=None)
s=reader.MonthlySupply([row],[cnt],ctx)
check(s.leaf('ART:A',0,'monthly_volume')[0]==0.0,'fixture_zero_preserved');check(s.count('ART:A',0)[:2]==(0,None),'fixture_leftbound_not_ipo')
for state,present,known in [('UNKNOWN_QUALITY',True,False),('KNOWN_DOMAIN_INVALID',True,True),('KNOWN_DOMAIN_INVALID',False,None)]:
 r=dict(row,volume_value=None,volume_state=state,volume_record_present=present,volume_known=known,volume_callback_clock=ctx['calendar'][0]['input_ready_at'])
 ss=reader.MonthlySupply([r],[cnt],ctx);v=ss.leaf('ART:A',0,'monthly_volume');check(v[0] is None and v[1]==state and v[2]==ctx['calendar'][0]['input_ready_at'],'fixture_unknown_null_absent_clock')
check(s.leaf('ART:A',0,'unbound')[1]=='UNKNOWN_UNIT','fixture_unknown_role')
reject(lambda:reader.MonthlySupply([row,row],[cnt],ctx),'fixture_duplicate');reject(lambda:reader.MonthlySupply([],[cnt],ctx),'fixture_missing_grid')
good=SimpleNamespace(ids=ctx['native_axis'],cal=ctx['calendar'],freq='monthly',input_refs=[],schedules={'200001':ctx['schedule']});check(s.bind(good) is good,'fixture_bind')
bad=copy.copy(good);bad.schedules={};reject(lambda:s.bind(bad),'fixture_wrong_clock_scope')
write('public_fixture_result.json',dict(checks=checks,issues=issues,real_reads=0));assert not issues
print('PUBLIC_FIXTURES_PASS PID',os.getpid(),flush=True)
# Observe actual pinned reader filesystem opens; no replacement of callback or loader logic.
observed=Counter();sidepaths={str(B/n):p for n,p in supplypins.items()}
def audit(event,args):
 if event=='open' and isinstance(args[0],(str,bytes)):
  p=os.fsdecode(args[0])
  if p in sidepaths:observed[p]+=1
sys.addaudithook(audit)
origpq=reader.pq.read_table
def capture(*a,**kw):
 t=origpq(*a,**kw);schemas['reader_'+str(len(schemas))]=str(t.schema);return t
reader.pq.read_table=capture
supply=reader.load(B)
reader.pq.read_table=origpq
for p,pin in sidepaths.items():
 check(observed[p]==1,'sidecar_actual_single_open',p);ledger.append(dict(path=p,bytes=pin['bytes'],sha256=pin['sha256'],category='numeric',opens=observed[p],method='pinned reader full buffer size+SHA checked'))
check(len(supply.ids)==2590 and len(set(supply.ids))==2590,'native_axis_2590_unique');check(len(supply.calendar)==38 and len(supply.cells)==98420,'full_month_keys')
# Once-per-file selected input checkpoints. Neither build_supply nor verification script imported.
def readpin(pin):
 p=B/pin['relative_path'];before=p.stat();raw=p.read_bytes();after=p.stat()
 assert len(raw)==pin['bytes'] and sha(raw)==pin['sha256'] and (before.st_size,before.st_mtime_ns)==(after.st_size,after.st_mtime_ns)
 ledger.append(dict(path=str(p),bytes=len(raw),sha256=sha(raw),category='numeric',opens=1));return raw
price={};counts={n:(0,None,supply.context['schedule']['signal_available_at']) for n in supply.ids};vol={};index={};targets=None;calendarrows=None
for pin in pins:
 raw=readpin(pin);name=Path(pin['relative_path']).name
 if name.endswith('.parquet'):
  table=pq.read_table(pa.BufferReader(raw));schemas[name]=str(table.schema);rows=table.to_pylist()
  if name=='target.parquet':targets=rows
  elif name=='volume.parquet':
   for r in rows:
    k=('SHARADAR:'+str(r['native_security_id']),r['month'].replace('-',''));assert k not in vol;vol[k]=r
  else:
   for r in rows:
    n='SHARADAR:'+str(r['permaticker']);k=(n,r['month'].replace('-',''));assert k not in price;price[k]=r
    current=counts[n]
    if r['vendor_observed_month_count']>current[0]:counts[n]=(r['vendor_observed_month_count'],r['endpoint_source_row_id'],norm(r['assumed_available_at']))
 elif name=='security_index_selected.csv.gz':index={int(r['permaticker']):r['source_min_date'] for r in csv.DictReader(io.StringIO(gzip.decompress(raw).decode()))}
 elif name=='calendar.csv.gz':calendarrows=list(csv.DictReader(io.StringIO(gzip.decompress(raw).decode())))
 print('CHECKPOINT',name,len(raw),flush=True)
check(['SHARADAR:'+str(r['permaticker']) for r in targets]==supply.ids,'target_order_exact')
# Calendar expected from independent next-session search using checkpoint trading sessions.
write('checkpoint_schema.json',dict(schemas=schemas,calendar_header=list(calendarrows[0]),target_header=list(targets[0])))
known={'VALID_STRICT_MONTH','PROJECT_INCOMPLETE_OR_INVALID_MONTH','NO_SOURCE_OBSERVATIONS'};statuscounts=Counter()
for (n,t),out in supply.cells.items():
 month=supply.calendar[t]['period_id'];at=supply.calendar[t]['input_ready_at'];p=price.get((n,month));v=vol.get((n,month))
 ordinal=-1 if p is None else p['endpoint_source_row_id'];val=None;state='KNOWN_DOMAIN_INVALID'
 if p is not None:
  x=p['last_observed_closeadj'];ok=p['last_price_is_calendar_final_session'] and (p['endpoint_field_issue_mask']&800)==0 and x is not None and math.isfinite(x) and x>0
  if ok:
   state='VALID' if norm(p['assumed_available_at'])==at else 'UNKNOWN_CLOCK'
   if state=='VALID':val=float(x)
 expected=(val,state,at,(ordinal,'closeadj_calendar_endpoint'))
 check(norm(supply.leaf(n,t,'price_index'))==norm(expected),'all_price_value_state_clock_locator',(n,t))
 if v is None:expected=(None,'KNOWN_DOMAIN_INVALID',at,('NO_PREPARED_VOLUME_MONTH',t));present=False;k=None;status=None;rawclock=None
 else:
  present=True;k=v['status'] in known;status=v['status'];rawclock=norm(v['max_dependency_assumed_available']);x=v['volume'] if status=='VALID_STRICT_MONTH' else None
  state='UNKNOWN_QUALITY' if not k else 'VALID' if x is not None and math.isfinite(x) else 'KNOWN_DOMAIN_INVALID'
  expected=(x if state=='VALID' else None,state,rawclock if state=='VALID' else at,(v['month'],status))
 check(norm(supply.leaf(n,t,'monthly_volume'))==norm(expected),'all_volume_callback',(n,t));check((out['volume_record_present'],out['volume_known'],out['volume_status'],norm(out['volume_raw_dependency_clock']))==(present,k,status,rawclock),'all_volume_presence_known_rawclock',(n,t))
 check(out['actual_published_at'] is None,'actual_publication_remains_null');statuscounts[str(status)]+=1
for n in supply.ids:
 low,ordinal,at=counts[n];date=index.get(int(n.split(':')[1]));upper=None if not date else max(0,(2020-int(date[:4]))*12+13-int(date[5:7]))
 exp=(low,upper,at,dict(lower_locator=None if ordinal is None else (ordinal,'NATIVE_OBSERVED_MONTH_COUNT_LOWER_BOUND'),upper_source_date=date,upper_source_pin=supply.context['security_index_pin']))
 check(norm(supply.count(n,37))==norm(exp),'all_count_bound_clock_locator',n);check(supply.counts[n]['actual_published_at'] is None,'count_publication_null')
 check(upper is None or low<=upper,'lower_le_upper',n)
# Full real context attachment without executing any factor.
c=SimpleNamespace(ids=supply.ids,cal=supply.calendar,freq='monthly',input_refs=supply.context['source_refs'],schedules={'202012':supply.context['schedule']})
check(supply.bind(c) is c and c.leaf_provider.__self__ is supply,'real_callback_bind_no_factor')
num=sum(r['bytes'] for r in ledger if r['category']=='numeric');meta=sum(r['bytes'] for r in ledger if r['category']=='metadata')
check(num<=32*2**20,'numeric_budget');check(meta<=32*2**20,'metadata_budget')
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
if sys.platform!='darwin':rss*=1024
check(rss<=2**30,'rss_budget')
write('read_ledger.json',dict(reads=ledger,numeric_bytes=num,metadata_bytes=meta,original_68_source_reads=0,factor_calls=0,method='exact buffers; reader full file validated internally; no syscall byte telemetry'))
write('result.json',dict(status='PASS' if not issues else 'ISSUES',PID=os.getpid(),actual_exit=0 if not issues else 1,checks=checks,issues=issues,status_counts=statuscounts,keys=98420,natives=2590,rss_peak_bytes=rss,seconds=time.time()-start,scope='Supply restoration only; no factor computation; checkpoint provenance conditional on accepted original preparation',numeric_bytes=num,metadata_bytes=meta))
print('RESULT',len(issues),'issues',num,'numeric bytes','RSS',rss,flush=True)
sys.exit(bool(issues))
