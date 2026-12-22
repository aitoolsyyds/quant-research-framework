from pathlib import Path
from datetime import date,datetime,timezone
from fractions import Fraction
from collections import Counter
import csv,json,hashlib,sys,os,math,time,resource,tracemalloc,gc,importlib.util
import numpy as np
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
import kernels as k
import oracle as reference
H=Path(__file__).resolve().parent
COLUMNS=['date','native_security_id','security_id','open','close','field_issue_mask','bar_close_at','assumed_available_at','published_at','available_at','source_snapshot_id','source_file_id','unit_version','origin','parquet_physical_ordinal','open_purpose_quality_ready','close_purpose_quality_ready','open_finite_domain_ready','close_finite_domain_ready']
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def checked(b):
 p=Path(b['path']);assert p.stat().st_size==b['bytes']and sha(p)==b['sha256'],'BOUND_INPUT_CHANGED';return p

def prepare():
 ready=json.loads((H/'READY.json').read_text())
 for b in ready['bindings'].values():checked(b)
 cfg=json.loads((H/'contract.json').read_text());r=json.loads(checked(cfg['cache_receipt']).read_text());assert r['status']=='CONTROLLER_ACCEPT_FULL_NAMESPACE2020_SHARED_QUOTE_CACHE';assert cfg['cache_delivery']['sha256']==r['manifest']['sha256'];delivery=json.loads(checked(cfg['cache_delivery']).read_text());assert delivery['files']['input_manifest.json']['sha256']==cfg['cache_input_manifest']['sha256'];manifest=json.loads(checked(cfg['cache_input_manifest']).read_text());return cfg,manifest,delivery

def main():
 cfg,manifest,delivery=prepare();gp=checked(cfg['v2_guard']);s=importlib.util.spec_from_file_location('pair_real_guard',gp);m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m);consumer=m.Calculator();stage=consumer.policy['stage5'];decisions=[]
 for spec in cfg['specs']:
  for field in spec['required_fields']:
   role={'stocks.close':'C','stocks.open':'O'}[field];d=consumer.reader.read_for_use(spec['source_id'],role,purpose='stage6_numeric_validation',**consumer.reader.guard_identity(),binding={'fields':[field]},stage5_approval={x:stage['approval'][x]for x in ['path','sha256']});assert d.allowed;decisions.append({'source_id':spec['source_id'],'field':field,'role':role,'allowed':True,'code':d.code})
 calendar=list(csv.DictReader(checked(cfg['calendar']).open()));dates=[x['session_date']for x in calendar];assert len(dates)==201
 pids=json.loads(checked(cfg['expected_pool']).read_text())['native_ids'];assert len(pids)==2590;index={p:i for i,p in enumerate(pids)};dateindex={date.fromisoformat(d):i for i,d in enumerate(dates)}
 units=json.loads(checked(cfg['units']).read_text());metadata={r['permaticker']:r for r in pq.read_table(checked(cfg['endpoint_metadata'])).to_pylist()};uc=json.loads(checked(cfg['cache_unit_contract']).read_text())
 run=H/'runs/pair018037_fullpool_20201231_v5';run.mkdir(parents=True,exist_ok=False);log=(run/'run.log').open('a',buffering=1)
 def say(x):z=json.dumps(x,ensure_ascii=False,default=str,allow_nan=False);print(z,flush=True);log.write(z+'\n')
 (run/'started.json').write_text(json.dumps({'actual_pid':os.getpid(),'argv':sys.argv,'at_utc':datetime.now(timezone.utc).isoformat(),'READY_sha256':sha(H/'READY.json')},indent=2)+'\n');say({'stage':'START','pid':os.getpid(),'source_ids':cfg['source_ids'],'current_pool':2590,'calendar_slots':201,'guards_before_body':len(decisions),'original_quote_reads':0})
 try:
  gc.collect();baseline=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;tracemalloc.start();t0=time.monotonic();pa.set_cpu_count(2);pa.set_io_thread_count(2);shape=(2590,201);opens=np.full(shape,np.nan);closes=np.full(shape,np.nan);ordinals=np.full(shape,-1,dtype=np.int64);unit_ready=np.ones(shape,dtype=bool)
  for row in units:
   i=index[row['native_security_id']]
   for j,day in enumerate(dates):unit_ready[i,j]=not row['explicit_unit_class']and(row['common_unit_start']is None or day>=row['common_unit_start'])
  source_stats=[];decoded=selected=0;nativevals=pa.array(pids,pa.int64())
  for part in manifest['parts']:
   p=Path(part['path']);stat=p.stat();assert stat.st_size==part['bytes']and sha(p)==part['sha256'];rel=str(p.relative_to(cfg['cache_root']));assert delivery['files'][rel]['sha256']==part['sha256'];source_stats.append({'path':str(p),'bytes':stat.st_size,'mtime_ns':stat.st_mtime_ns,'sha256':part['sha256']});f=pq.ParquetFile(p,memory_map=False,pre_buffer=False);names=f.schema_arrow.names;groups=[]
   for rg in range(f.metadata.num_row_groups):
    st=f.metadata.row_group(rg).column(names.index('date')).statistics
    if st and st.has_min_max and(st.max<date.fromisoformat(dates[0])or st.min>date(2020,12,31)):continue
    groups.append(rg)
   for batch in f.iter_batches(columns=COLUMNS,row_groups=groups,batch_size=8192,use_threads=False):
    decoded+=len(batch);table=pa.Table.from_batches([batch]);table=table.filter(pc.and_(pc.greater_equal(table['date'],pa.scalar(date.fromisoformat(dates[0]))),pc.is_in(table['native_security_id'],value_set=nativevals)))
    for row in table.to_pylist():
     i=index[row['native_security_id']];j=dateindex[row['date']];assert ordinals[i,j]==-1;assert row['security_id']=='SHARADAR:'+str(row['native_security_id'])and row['origin']=='REAL';assert row['published_at']is None and row['available_at']is None;assert row['unit_version']==uc['unit_version']and row['source_snapshot_id']==manifest['source_snapshot_id']and row['source_file_id']==manifest['source_file_id'];assert row['bar_close_at']==datetime.fromisoformat(calendar[j]['close'])and row['assumed_available_at']==datetime.fromisoformat(calendar[j]['assumed_available_at'])and row['assumed_available_at']<=datetime.fromisoformat(cfg['time_policy']['signal'])
     for field,mask,array in [('open',897,opens),('close',776,closes)]:
      v=row[field];ready=(row['field_issue_mask']&mask)==0;domain=type(v)in(int,float)and math.isfinite(v)and v>0;assert ready==row[field+'_purpose_quality_ready']and domain==row[field+'_finite_domain_ready']
      if ready and domain and unit_ready[i,j]:array[i,j]=v
     ordinals[i,j]=row['parquet_physical_ordinal'];selected+=1
  say({'stage':'CACHE_READ_COMPLETE','cache_rows_decoded':decoded,'selected_observations':selected,'matrix_bytes':opens.nbytes+closes.nbytes+ordinals.nbytes+unit_ready.nbytes,'seconds':time.monotonic()-t0});expressions={};pairs={};reasons={};oracle018={};oracle037={}
  for i,p in enumerate(pids):
   good018=np.isfinite(opens[i,-10:]).all()and np.isfinite(closes[i,-10:]).all();good037=np.isfinite(opens[i]).all()and np.isfinite(closes[i]).all()
   expressions[p]=k.component018(opens[i,-10:],closes[i,-10:])if good018 else None;pairs[p]=k.component037(opens[i],closes[i])if good037 else None
   oracle018[p]=reference.scalar018(opens[i,-10:],closes[i,-10:])if good018 else None;oracle037[p]=reference.scalar037(opens[i],closes[i])if good037 else None
   assert pairs[p]==oracle037[p],'037_EXACT_COMPONENT_MISMATCH'
   for sid,good,start,v in [('018',good018,191,expressions[p]),('037',good037,0,pairs[p])]:
    why=[]
    if not good:
     if not unit_ready[i,start:].all():why.append('KNOWN_UNIT_OR_PRECOMMON_SEPARATION')
     if (ordinals[i,start:]<0).any():why.append('REQUIRED_OBSERVATION_MISSING')
     if not why:why.append('REQUIRED_FIELD_QUALITY_OR_DOMAIN_INVALID')
    elif v is None:why.append('ZERO_VARIANCE_PEARSON')
    reasons[sid,p]=why
   if(i+1)%500==0:say({'stage':'EXACT_COMPONENTS','native_completed':i+1})
  values018,bounds,proof=k.rank018(expressions);keya={p:None if v is None else v[0]for p,v in pairs.items()};a=k.rank(keya)
  # Independent Decimal160 composite and exact raw-sum moment order.
  e018=reference.ranks(oracle018);ea=reference.ranks({p:None if v is None else v[0]for p,v in oracle037.items()});expected018={p:None if e018[p]is None else-e018[p]for p in pids}
  # 037 second rank uses O-C on every current valid O/C, independent of long correlation availability.
  # The first rank is independent; missing long correlation must not exclude valid raw O-C from its pool.
  short={p:None if not(np.isfinite(opens[i,-1])and np.isfinite(closes[i,-1]))else Fraction.from_float(float(opens[i,-1]))-Fraction.from_float(float(closes[i,-1]))for i,p in enumerate(pids)}
  b=k.rank(short);eb=reference.ranks(short);values037={p:None if a[p]is None or b[p]is None else a[p]+b[p]for p in pids};expected037={p:None if ea[p]is None or eb[p]is None else ea[p]+eb[p]for p in pids}
  outputs=[];issues=[];counts={}
  for sid,vals,ex in [('018',values018,expected018),('037',values037,expected037)]:
   n=sum(x is not None for x in vals.values());count=Counter()
   for i,p in enumerate(pids):
    v=vals[p];expected=ex[p];ok=v==expected
    if not ok:issues.append({'sid':sid,'native':p,'actual':str(v),'expected':str(expected)})
    why=reasons[sid,p];count.update(why);meta=metadata[p]
    outputs.append({'source_id':'FORMULAIC101:'+sid,'source_version':next(s['source_version']for s in cfg['specs']if s['source_id']=='FORMULAIC101:'+sid),'project_version':cfg['operator_profile'][sid+'_version'],'native_security_id':p,'security_id':'SHARADAR:'+str(p),'origin':'REAL','period_id':'2020-12-31','signal_available_at':cfg['time_policy']['signal'],'input_frequency':'daily','score_frequency':'daily','raw':None if v is None else float(v),'raw_exact_fraction':None if v is None else str(v),'oracle_exact_fraction':None if expected is None else str(expected),'oracle_pass':ok,'value_status':'INVALID'if v is None else'VALID','invalid_reasons':why,'full_denominator':2590,'valid_endpoint_denominator':n,'component1_valid_denominator':proof['valid_denominator']if sid=='018'else sum(x is not None for x in keya.values()),'component2_valid_denominator':None if sid=='018'else sum(x is not None for x in short.values()),'018_exact_expression':str(expressions[p])if sid=='018'and expressions[p]is not None else None,'018_proven_lower':str(bounds[p][0])if sid=='018'and p in bounds else None,'018_proven_upper':str(bounds[p][1])if sid=='018'and p in bounds else None,'037_corr_order_key':str(keya[p])if sid=='037'and keya[p]is not None else None,'037_OC_key':str(short[p])if sid=='037'and short[p]is not None else None,'endpoint_source_ordinal':None if ordinals[i,-1]<0 else int(ordinals[i,-1]),'paired_history':meta['venue_has_paired_history_events'],'transition_current':meta['transition_adjacent_session_uncertainty'],'strict_known_at_proven':False,'known_at_status':meta['known_at_status']})
   counts[sid]={'full_denominator':2590,'valid':n,'invalid_reason_counts':dict(count)};say({'stage':'FORMULA_COMPLETE','source_id':sid,**counts[sid]})
  assert len(outputs)==5180 and len({(x['source_id'],x['native_security_id'])for x in outputs})==5180
  # Sorted keys/ranks are invariant to iteration order, not chunk-local ranks.
  assert k.rank(dict(reversed(list(short.items()))))==b;assert k.rank018(dict(reversed(list(expressions.items()))))[0]==values018
  tracked=tracemalloc.get_traced_memory()[1];tracemalloc.stop();rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;prepare()
  for st in source_stats:
   now=Path(st['path']).stat();assert(now.st_size,now.st_mtime_ns)==(st['bytes'],st['mtime_ns'])
  table=pa.Table.from_pylist(outputs);pq.write_table(table,run/'raw_outputs.parquet',compression='zstd');(run/'raw_outputs.json').write_text(json.dumps(outputs,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
  result={'status':'PASS2_SCOPED_PROJECT_CASES_PENDING_CONTROLLER'if not issues else'ISSUES','actual_pid':os.getpid(),'outputs':5180,'counts':counts,'issues':issues,'root_interval_proof':proof,'guard_before_body':decisions,'cache_rows_decoded':decoded,'selected_observations':selected,'original_quote_source_reads':0,'matrix_bytes':opens.nbytes+closes.nbytes+ordinals.nbytes+unit_ready.nbytes,'metadata_baseline_RSS':baseline,'RSS':rss,'data_phase_python_peak':tracked,'active_plus_output_below128MiB':tracked+table.nbytes<=128*1024**2,'RSS_below1GiB':rss<=1024**3,'elapsed_seconds':time.monotonic()-t0,'new_effects_or_labels':0,'fraction_primary_exact_matches':not issues};(run/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(run/'input_bindings.json').write_text(json.dumps(source_stats,indent=2)+'\n');code=0 if not issues and result['active_plus_output_below128MiB']and result['RSS_below1GiB']else 2;(run/'exit.json').write_text(json.dumps({'actual_exit':code,'pid':os.getpid()})+'\n');say({'stage':'COMPLETE','issues':len(issues),'RSS':rss,'data_phase_python_peak':tracked,'exit':code})
 except BaseException as e:
  import traceback
  (run/'failure.txt').write_text(traceback.format_exc());(run/'exit.json').write_text(json.dumps({'actual_exit':1,'pid':os.getpid(),'error':repr(e)})+'\n');say({'stage':'FAILED','error':repr(e)});raise
 finally:log.close()
 if code:sys.exit(code)
if __name__=='__main__':main()
