from pathlib import Path
from datetime import datetime
from fractions import Fraction as F
import os,sys,json,time,hashlib,resource,traceback,collections,shutil,math
import pyarrow as pa,pyarrow.parquet as pq
import bridge
H=Path(__file__).resolve().parent;P=bridge.PLAN;R=H/'run_real1';R.mkdir(exist_ok=False);start=time.monotonic();paid=[];events=[];outbytes=0
pa.set_cpu_count(2);pa.set_io_thread_count(2)
def audit(e,a):
 if e=='open' and isinstance(a[0],(str,bytes)):
  p=Path(os.fsdecode(a[0])).resolve()
  if p.is_relative_to(H.parent):events.append(dict(path=str(p),mode=str(a[1]),flags=a[2]))
sys.addaudithook(audit)
def put(n,x):
 global outbytes
 b=(json.dumps(x,ensure_ascii=False,default=str,allow_nan=False,separators=(',',':'))+'\n').encode()
 if outbytes+len(b)>32*1024**2:raise RuntimeError('OUTPUT32MIB_CAP')
 (R/n).write_bytes(b);outbytes+=len(b);return dict(path=str(R/n),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def log(x):
 text=json.dumps(x,ensure_ascii=False,default=str);print(text,flush=True)
 with (R/'stdout.log').open('a') as f:f.write(text+'\n')
def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
try:
 log(dict(stage='START_REAL56',PID=os.getpid(),paid_opens=0,scope='48+8 exact IDs; ALXN only11'))
 if shutil.disk_usage(H).free<2*1024**3:raise RuntimeError('DISK_LT2GIB')
 ready=json.loads((H/'CODE_READY.json').read_text())
 for r in ready['pins']:
  b=Path(r['path']).read_bytes();assert len(b)==r['bytes'] and hashlib.sha256(b).hexdigest()==r['sha256'],'CODE_PIN'
 guards=json.loads((H/'role_preflight.json').read_text());assert guards['allowed']==56
 e=bridge.Engine();tables=[]
 for pin in P['packets']:
  p=Path(pin['path']);assert p.stat().st_size==pin['bytes']
  with p.open('rb') as f:buf=f.read(1048577)
  paid.append(dict(path=str(p),bytes=len(buf),sha256=hashlib.sha256(buf).hexdigest(),opens=1));put('paid_IO.json',dict(reads=paid,opens=len(paid),bytes=sum(r['bytes'] for r in paid)))
  if len(buf)!=pin['bytes'] or hashlib.sha256(buf).hexdigest()!=pin['sha256'] or sum(r['bytes'] for r in paid)>1048576:raise RuntimeError('INPUT_BOUND_SHA_OR_CAP')
  table=pq.read_table(pa.BufferReader(buf),use_threads=True);tables.append(table);del buf
 if sum(t.num_rows for t in tables)>23156:raise RuntimeError('ROW_CAP')
 base,long=[t.to_pylist() for t in tables];arrow=sum(t.nbytes for t in tables);e.prepare(base,long)
 put('input_validation.json',dict(base_rows=len(base),long_rows=len(long),Arrow_bytes=arrow,base_observed=sum(r['source_observation_present'] for r in base),long_observed=sum(r['source_observation_present'] for r in long),origin='REAL accepted snapshots',ids=P['ids'],ALXN=P['long_id'],ALXN_only_sources=P['long11'],logical_month_rows={s:len(mm) for s,mm in e.monthly.items()},all_actual_times_NULL=all(r['published_at'] is None and r['available_at'] is None for r in base+long)))
 put('input_locator_index.json',e.raw_refs);put('prepared_monthly.json',e.monthly);del base,long,tables
 log(dict(stage='TWO_INPUTS_DECODED_ONCE',bytes=sum(r['bytes'] for r in paid),Arrow_bytes=arrow,RSS=rss()))
 pins=[];summary=[];allrows=[];errors=[]
 for k,sid in enumerate(P['source_ids']):
  if time.monotonic()-start>600 or rss()>1024**3:raise RuntimeError('WALL_RSS_CHECKPOINT_STOP')
  ids=P['ids']+([P['long_id']] if sid in P['long11'] else []);out=[]
  for native in ids:
   try:z=e.calculate(sid,native)
   except Exception as ex:
    errors.append(dict(source_id=sid,native=native,error=str(ex),traceback=traceback.format_exc()));z=dict(source_id=sid,security_id='SHARADAR:'+str(native),native_security_id=native,period_id=P['period'],origin='REAL',test_only=False,raw=None,status='HELD',reason='EXECUTION_ERROR:'+str(ex))
   out.append(z)
  pins.append(put(f'source_{k:02}.json',out));allrows+=out;summary.append(dict(source_id=sid,outputs=len(out),states=dict(collections.Counter(z['status'] for z in out))))
  put('progress.json',dict(PID=os.getpid(),sources_done=k+1,total56=True,outputs=len(allrows),errors=len(errors),seconds=time.monotonic()-start,RSS=rss(),paid_opens=len(paid)))
  if (k+1)%10==0 or k+1==56:log(dict(stage='SOURCE_COMMITTED',done=k+1,outputs=len(allrows),errors=len(errors),RSS=rss()))
 # Independent small exact answers from this run's prepared inputs, no old answer reads.
 literal=[]
 def compare(sid,native,ans,method):
  r=next(r for r in allrows if r['source_id']==sid and r['native_security_id']==native)
  ok=r['status']=='FINITE' and abs(r['raw']-float(ans))<=1e-12+1e-10*abs(float(ans));literal.append(dict(source_id=sid,native_id=native,answer=str(ans),actual=r['raw'],pass_check=ok,method=method));assert ok,'LITERAL_DIFF:'+sid
 for native in P['ids']:
  s='SHARADAR:'+str(native);last=e.rowlookup[s,e.cal[-1]];compare('JKP153:prc',native,F(last['closeunadj']),'abs native nominal endpoint; positive inputs')
  compare('OSAP:2026.10:Price',native,math.log(last['closeunadj']),'stdlib ln raw nominal, not adjusted close')
  obs=[r for r in e.daily[s] if r['source_observation_present'] and str(r['session_date'])[:7]>='2020-01' and e.good(r,'close')];cur=[r for r in obs if str(r['session_date'])[:7]=='2020-12'];compare('OSAP:2026.10:High52',native,F(cur[-1]['close'])/F(max(r['close'] for r in obs)),'independent last-current nonNULL / all daily maximum in12calendar-month window')
 for native in P['ids']:
  sid='OSAP:2026.10:Mom6m';r=next(r for r in allrows if r['source_id']==sid and r['native_security_id']==native)
  if r['status']=='FINITE':
   mm=e.monthly['SHARADAR:'+str(native)];ans=F(1)
   for lag in range(1,6):ans*=1+F(mm[-1-lag]['value'])
   compare(sid,native,ans-1,'Fraction product five calendar lags, independently written')
 for sid in P['long11']:
  if P['monthly48'][sid]['group']=='JKP31':
   sp=P['monthly48'][sid]['parameters'];mm=e.monthly['SHARADAR:'+str(P['long_id'])];lags=sp['annual_lags'] if sp['part']=='an' else [x for x in sp['all_lags'] if x not in set(sp['annual_lags'])];ans=sum((F(mm[-1-lag]['value']) for lag in lags),F())/len(lags);compare(sid,P['long_id'],ans,'Fraction direct disjoint seasonal mean; no production subtraction/oracle import');break
 put('independent_small_literals.json',literal)
 keys=[(r['source_id'],r['native_security_id'],r['period_id']) for r in allrows];expected={(s,n,P['period']) for s in P['source_ids'] for n in P['ids']+([P['long_id']] if s in P['long11'] else [])};assert len(keys)==len(set(keys)) and set(keys)==expected and len(keys)==179
 result=dict(status='COMPLETE_REAL56_WITH_LOCAL_ISSUES' if errors else'COMPLETE_REAL56_WAIT_CONTROLLER',PID=os.getpid(),actual_exit=0,sources=56,rows=len(allrows),states=dict(collections.Counter(r['status'] for r in allrows)),errors=errors,sources_summary=summary,paid_reads=paid,payload_bytes=sum(r['bytes'] for r in paid),Arrow_bytes=arrow,seconds=time.monotonic()-start,peak_self_RSS=rss(),literal_checks=len(literal),math_count_added=0,API_count_added=0,effects=0)
 put('result.json',result);put('source_outputs_manifest.json',dict(files=pins,expected_keys=179));put('open_events.json',events);log(dict(stage='TERMINAL',PID=os.getpid(),status=result['status'],rows=len(allrows),states=result['states'],errors=len(errors),seconds=result['seconds'],RSS=rss()))
except BaseException:
 put('failure.json',dict(PID=os.getpid(),paid_reads=paid,seconds=time.monotonic()-start,RSS=rss(),traceback=traceback.format_exc()));put('open_events_failure.json',events);log(dict(stage='FAILED_SAVED',error=traceback.format_exc(),PID=os.getpid()));raise
