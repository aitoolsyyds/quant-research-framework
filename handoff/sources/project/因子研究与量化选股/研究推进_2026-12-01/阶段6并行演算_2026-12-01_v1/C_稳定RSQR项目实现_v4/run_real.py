from pathlib import Path
import sys,json,hashlib,datetime,os,csv,resource,tracemalloc,math
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent
from stable_ols import point,WINDOWS,VERSION
V3=H.parent/'C_共享时序算子扩展_v3';sys.path.insert(0,str(V3))
from adapter import Calculator,ClosePacket,_REAL_VERIFIED_CAPABILITY
from oracle import qlib_scalar
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def verify():
 ready=json.loads((H/'READY.json').read_text())
 for ref in ready['bindings'].values():
  p=Path(ref['path']);assert p.stat().st_size==ref['bytes']and sha(p)==ref['sha256'],'FROZEN_BINDING_CHANGED'
 cfg=json.loads((H/'contract.json').read_text());ir=json.loads(Path(cfg['inputs']['input_receipt']['path']).read_text());assert ir['status']=='CONTROLLER_ACCEPTED_RSI_REAL_INPUT';auth=json.loads(Path(cfg['authorization']['path']).read_text());assert auth['status']=='AUTHORIZED_STABLE_PROJECT_NUMERIC_IMPLEMENTATIONS_WITH_EXPLICIT_SOURCE_DIFF';return cfg
cfg=verify();c=Calculator();src=c.v2.policy['stage5'];decision=c.v2.reader.read_for_use('QLIB::RSQR','close',purpose='stage6_numeric_validation',**c.v2.reader.guard_identity(),binding={'fields':['stocks.close']},stage5_approval={k:src['approval'][k]for k in ['path','sha256']});assert decision.allowed
run=H/'runs/stable_rsqr_fixed3_202012_v4';run.mkdir(parents=True,exist_ok=False);log=(run/'run.log').open('a',buffering=1)
def say(d):t=json.dumps(d,ensure_ascii=False,default=str,allow_nan=False);print(t,flush=True);log.write(t+'\n')
say({'stage':'START','pid':os.getpid(),'at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'origin':'REAL','project_version':VERSION,'source_guard_before_body':decision.code})
try:
 baseline=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;tracemalloc.start();arrow0=pa.total_allocated_bytes()
 with Path(cfg['inputs']['calendar']['path']).open()as f:cal=list(csv.DictReader(f))
 dates=tuple(x['session_date']for x in cal);assert len(dates)==756 and dates==tuple(sorted(set(dates)))and dates[0]=='2018-01-02'and dates[-1]=='2020-12-31'
 tab=pq.ParquetFile(cfg['inputs']['packet']['path']).read(use_threads=False);assert tab.num_rows==2268;grid=tab.to_pylist();results=[];issues=[]
 variants=[v for v in c.contract['qlib_variants']if v['source_id']=='QLIB::RSQR'];assert len(variants)==5
 for native in [107345,108317,108939]:
  rr=sorted([x for x in grid if x['native_security_id']==native],key=lambda x:x['session_date']);assert tuple(str(x['session_date'])[:10]for x in rr)==dates
  for i,x in enumerate(rr):
   assert x['origin']=='REAL'and x['published_at']is None and x['available_at']is None
   if x['source_observation_present']:assert x['source_snapshot_id']=='sharadar-full-history-2026-12-01-fixed-snapshot'and c.hh.aware(x['assumed_available_at'].isoformat())==c.hh.aware(cal[i]['assumed_available_at'])
  p=ClosePacket('REAL','SHARADAR:'+str(native),dates,tuple(x['close_at']for x in cal),tuple(x['assumed_available_at']for x in cal),tuple(x['close']for x in rr),tuple(x['source_observation_present']for x in rr),tuple(x['field_issue_mask']for x in rr),tuple(x['parquet_physical_ordinal']for x in rr),'sharadar-full-history-2026-12-01-fixed-snapshot','legacy-first-strictly-next-XNAS-session-close-v1-assumption','USD/fixed-snapshot split-adjusted share')
  for v in variants:
   source,series,clean=c.calculate(v['source_id'],v['variant_key'],v['source_version'],p,_real_capability=_REAL_VERIFIED_CAPABILITY);w=v['source_variant']['parameter'];project=point(clean,w);want=qlib_scalar(v['source_variant'],clean,755);a=project['raw'];diff=None if a is None or want is None else abs(a-want);ok=(a is None)==(want is None)and(diff is None or diff<=1e-12+1e-10*abs(want))
   x={'source_id':'QLIB::RSQR','source_version':v['source_version'],'project_version':VERSION,'variant_key':v['variant_key'],'window':w,'security_id':p.security_id,'origin':'REAL','period_id':'2020-12-31','signal_available_at':c.hh.aware(cal[-1]['assumed_available_at']).isoformat(),'source_native_diagnostic':source['raw'],'source_diagnostic_status':source['value_status'],'project_raw':a,'project_OLS_details':project,'independent_Fraction_expected':want,'abs_diff':diff,'oracle_pass':ok,'native_project_abs_diff':None if a is None or source['raw']is None else abs(a-source['raw']),'input_quality':source['input_quality']};results.append(x)
   if not ok:issues.append(x)
   say({'stage':'REAL_PROJECT_VALUE',**x})
 current,tracked_peak=tracemalloc.get_traced_memory();tracemalloc.stop();peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;verify();result={'status':'PASS_STABLE_PROJECT_SCOPED_REAL_PENDING_CONTROLLER'if not issues else'ISSUES_PRESERVED','outputs':results,'issues':issues,'guard_before_body':{'source_id':'QLIB::RSQR','role':'close','allowed':decision.allowed,'code':decision.code},'packet_rows':2268,'packet_bytes':cfg['inputs']['packet']['bytes'],'arrow_table_nbytes':tab.nbytes,'data_phase_python_alloc_peak':tracked_peak,'arrow_alloc_delta':pa.total_allocated_bytes()-arrow0,'baseline_process_peak':baseline,'total_peak':peak,'peak_increment':peak-baseline,'tracked_python_plus_arrow_below128MiB':tracked_peak+tab.nbytes<=128*1024**2,'total_RSS_below512MiB':peak<=512*1024**2,'new_source_reads':0,'effects':0}
 (run/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False)+'\n');exitcode=0 if not issues and result['tracked_python_plus_arrow_below128MiB']and result['total_RSS_below512MiB']else 2
 (run/'exit.json').write_text(json.dumps({'exit':exitcode,'pid':os.getpid()})+'\n');say({'stage':'COMPLETE','outputs':15,'issues':len(issues),'total_peak':peak,'data_phase_peak':tracked_peak,'exit':exitcode})
except BaseException as e:
 import traceback
 (run/'failure.txt').write_text(traceback.format_exc());(run/'exit.json').write_text(json.dumps({'exit':1,'error':repr(e)})+'\n');say({'stage':'FAILED','error':repr(e)});raise
finally:log.close()
if exitcode:sys.exit(exitcode)
