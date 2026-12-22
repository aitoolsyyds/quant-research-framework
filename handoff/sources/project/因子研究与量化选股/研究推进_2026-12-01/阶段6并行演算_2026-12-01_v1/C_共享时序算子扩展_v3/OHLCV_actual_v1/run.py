from pathlib import Path
import json,sys,hashlib,importlib.util,csv,os,datetime,resource,tracemalloc,math
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def verify():
 ready=json.loads((H/'READY.json').read_text())
 for ref in ready['bindings'].values():
  p=Path(ref['path']);assert p.stat().st_size==ref['bytes']and sha(p)==ref['sha256'],'FROZEN_BINDING_CHANGED'
 return json.loads((H/'contract.json').read_text())
cfg=verify();old=Path(cfg['v2_root']);sys.path.insert(0,str(old))
from dispatcher import Calculator
from real_rank import RealRankWindow
from oracle import expected
c=Calculator();sids=['QLIB::KMID','FORMULAIC101:012','FORMULAIC101:101']
# All existing source+field guards before any packet body read or allocation baseline.
for sid in sids:c._guard(c.request(sid))
run=H/'run';run.mkdir(exist_ok=False);log=(run/'run.log').open('a',buffering=1)
def event(d):t=json.dumps(d,ensure_ascii=False,allow_nan=False,default=str);print(t,flush=True);log.write(t+'\n')
event({'stage':'START','pid':os.getpid(),'at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'origin':'REAL','new_source_scans':0})
try:
 baseline=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;tracemalloc.start();arrow0=pa.total_allocated_bytes()
 receipt=json.loads(Path(cfg['acceptance']['path']).read_text());assert receipt['status']=='CONTROLLER_ACCEPT_SHARED_OHLCV_FIXED3_REAL_INPUT'and receipt['C_last5']==cfg['packet']
 table=pq.ParquetFile(cfg['packet']['path']).read(use_threads=False);assert table.num_rows==15;rows=table.to_pylist();byid={n:[]for n in [107345,108317,108939]}
 for x in rows:
  assert x['native_security_id']in byid and x['security_id']=='SHARADAR:'+str(x['native_security_id'])and x['origin']=='REAL'and x['source_observation_present']
  assert x['source_snapshot_id']=='sharadar-full-history-2026-12-01-fixed-snapshot'and x['published_at']is None and x['available_at']is None
  byid[x['native_security_id']].append(x)
 results=[];diffs=[];trace=[]
 for sid in sids:
  fields=[f.split('.')[1]for f in c.policy['entries'][sid]['fields']];prepared=[]
  for native,rr in byid.items():
   rr.sort(key=lambda x:x['session_date']);assert [str(x['session_date'])[:10]for x in rr]==cfg['dates']
   for i,x in enumerate(rr):
    mask=x['field_issue_mask'];assert type(mask)is int and x['parquet_physical_ordinal']is not None
    valid={}
    for f in fields:
     bits={'open':0,'high':1,'low':2,'close':3,'volume':4};fm=(1<<8)|(1<<9)|(1<<bits[f])
     if f in ['open','high','low']:fm|=1<<7
     ready=(mask&fm)==0;assert x[f+'_purpose_quality_ready']==ready
     value=x[f];finite=type(value)in(int,float)and math.isfinite(value);domain=finite and(value>=0 if f=='volume'else value>0)
     available=x['assumed_available_at']<=x['score_at'];valid[f]=ready and domain and available;assert x[f+'_usable']==valid[f]
    assert c.helpers.aware(x['assumed_available_at'].isoformat())==c.helpers.aware(x['calendar_assumed_available_at'].isoformat())
    assert c.helpers.aware(x['bar_close_at'].isoformat())==c.helpers.aware(x['calendar_bar_close_at'].isoformat())
    prepared.append({'origin':'REAL','security_id':'SHARADAR:'+str(native),'session_date':cfg['dates'][i],'snapshot':x['source_snapshot_id'],'bar_close_at':x['calendar_bar_close_at'].isoformat(),'assumed_available_at':x['calendar_assumed_available_at'].isoformat(),'values':{f:x[f]for f in fields},'valid':valid})
    trace.append({'source_id':sid,'native':native,'date':cfg['dates'][i],'source_ordinal':x['parquet_physical_ordinal'],'mask':mask,'fields_valid':valid})
  rr=byid[107345];p=RealRankWindow(tuple(prepared),tuple(cfg['dates']),tuple(x['calendar_bar_close_at'].isoformat()for x in rr),tuple(x['calendar_assumed_available_at'].isoformat()for x in rr),tuple('SHARADAR:'+str(n)for n in byid),'sharadar-full-history-2026-12-01-fixed-snapshot','legacy-first-strictly-next-XNAS-session-close-v1-assumption',c.policy['price_unit'],c.policy['volume_unit'])
  outputs=c._calculate_bound(c.request(sid),p,5);answer=expected(sid,p.rows,p.security_ids,p.calendar)
  for x in outputs:
   if x['period_id']!='2020-12-31':continue
   e=answer[x['security_id'],x['period_id']];a=x['raw'];assert(a is None)==(e is None)
   diff=None if e is None else abs(a-float(e));assert diff is None or diff<=1e-12+1e-12*abs(float(e))
   results.append(x);diffs.append({'source_id':sid,'native':x['security_id'],'expected_Fraction':None if e is None else str(e),'abs_diff':diff});event({'stage':'REAL_VALUE',**x})
 current,peaktracked=tracemalloc.get_traced_memory();tracemalloc.stop();verify();peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
 out={'status':'PASS_SCOPED_OHLCV_NUMERIC_PENDING_CONTROLLER','outputs':results,'oracle':diffs,'trace':trace,'guard_decisions_before_read':c.decisions,'rows_read':15,'packet_bytes':cfg['packet']['bytes'],'arrow_table_nbytes':table.nbytes,'baseline_process_peak':baseline,'total_peak':peak,'process_increment':peak-baseline,'data_phase_python_alloc_peak':peaktracked,'arrow_alloc_delta':pa.total_allocated_bytes()-arrow0,'total_budget_pass':peak<=512*1024**2,'tracked_python_plus_arrow_within128MiB':peaktracked+table.nbytes<=128*1024**2,'new_source_reads':0}
 assert len(results)==9 and out['total_budget_pass']and out['tracked_python_plus_arrow_within128MiB'];(run/'result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2,allow_nan=False)+'\n');(run/'exit.json').write_text(json.dumps({'exit':0,'pid':os.getpid()})+'\n');event({'stage':'COMPLETE','rows':9,'max_oracle_diff':max(d['abs_diff']or 0 for d in diffs),'total_peak':peak,'data_alloc_peak':peaktracked,'exit':0})
except BaseException as e:
 import traceback
 (run/'failure.txt').write_text(traceback.format_exc());(run/'exit.json').write_text(json.dumps({'exit':1,'error':repr(e)})+'\n');event({'stage':'FAILED','error':repr(e)});raise
finally:log.close()
