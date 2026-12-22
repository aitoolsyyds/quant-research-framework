from pathlib import Path
from datetime import date,datetime,timezone
from fractions import Fraction
from collections import Counter
import json,hashlib,sys,csv,os,time,resource,tracemalloc,gc,importlib.util,math
import numpy as np
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
from kernels import Production,IDS
from oracle import SourceASTOracle
H=Path(__file__).resolve().parent;FIELDS=['open','high','low','close','volume']
COLUMNS=['date','native_security_id','security_id',*FIELDS,'field_issue_mask','bar_close_at','assumed_available_at','published_at','available_at','source_snapshot_id','source_file_id','unit_version','origin','parquet_physical_ordinal',*[x for f in FIELDS for x in [f+'_purpose_quality_ready',f+'_finite_domain_ready']]]
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def checked(b):
 p=Path(b['path']);assert p.stat().st_size==b['bytes']and sha(p)==b['sha256'],'BOUND_INPUT_CHANGED';return p

def prepare():
 for b in json.loads((H/'READY.json').read_text())['bindings'].values():checked(b)
 c=json.loads((H/'contract.json').read_text());r=json.loads(checked(c['cache_receipt']).read_text());assert r['status']=='CONTROLLER_ACCEPT_FULL_NAMESPACE2020_SHARED_QUOTE_CACHE';assert c['cache_delivery']['sha256']==r['manifest']['sha256'];delivery=json.loads(checked(c['cache_delivery']).read_text());assert delivery['files']['input_manifest.json']['sha256']==c['cache_input_manifest']['sha256'];return c,json.loads(checked(c['cache_input_manifest']).read_text()),delivery

def main():
 cfg,manifest,delivery=prepare();sp=importlib.util.spec_from_file_location('eight_guard',checked(cfg['v2_guard']));g=importlib.util.module_from_spec(sp);sys.modules[sp.name]=g;sp.loader.exec_module(g);consumer=g.Calculator();stage=consumer.policy['stage5'];guards=[]
 for spec in cfg['specs']:
  for binding in spec['stage6_conditions_preserved']['explicit_input_bindings']:
   role=binding['input'];fields=cfg['return_role_selection'][role];d=consumer.reader.read_for_use(spec['source_id'],role,purpose='stage6_numeric_validation',**consumer.reader.guard_identity(),binding={'fields':fields},stage5_approval={k:stage['approval'][k]for k in ['path','sha256']});assert d.allowed;guards.append({'source_id':spec['source_id'],'role':role,'fields':fields,'allowed':True,'code':d.code})
 calendar=list(csv.DictReader(checked(cfg['calendar']).open()));dates=[r['session_date']for r in calendar];assert len(dates)==253 and dates[-1]=='2020-12-31';schedule=json.loads(checked(cfg['pool_schedule']).read_text());pids=schedule['raw_request_union'];pools=[schedule['historical_pools'].get(day,[])for day in dates];assert pools[-1]==json.loads(checked(cfg['expected_pool']).read_text())['native_ids'];index={p:i for i,p in enumerate(pids)};units=json.loads(checked(cfg['units']).read_text());metadata={r['permaticker']:r for r in pq.read_table(checked(cfg['endpoint_metadata'])).to_pylist()};uc=json.loads(checked(cfg['cache_unit_contract']).read_text())
 run=H/'runs/eight_price_return_fullpool_20201231_v6';run.mkdir(parents=True,exist_ok=False);log=(run/'run.log').open('a',buffering=1)
 def say(x):z=json.dumps(x,ensure_ascii=False,default=str,allow_nan=False);print(z,flush=True);log.write(z+'\n')
 (run/'started.json').write_text(json.dumps({'actual_pid':os.getpid(),'at_utc':datetime.now(timezone.utc).isoformat(),'argv':sys.argv,'READY_sha256':sha(H/'READY.json')},ensure_ascii=False,indent=2)+'\n');say({'stage':'START','pid':os.getpid(),'source_ids':cfg['source_ids'],'return_profile':cfg['operator_profile']['return_version'],'current_pool':2590,'historical_raw_union':len(pids),'guards_before_body':len(guards),'original_source_reads':0})
 try:
  pa.set_cpu_count(2);pa.set_io_thread_count(2);gc.collect();baseline=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;tracemalloc.start();t0=time.monotonic();shape=(len(pids),253);matrices={f:np.full(shape,np.nan)for f in FIELDS};ordinals=np.full(shape,-1,dtype=np.int64);unit_ready=np.ones(shape,dtype=bool)
  for r in units:
   i=index[r['native_security_id']]
   for j,day in enumerate(dates):unit_ready[i,j]=not r['explicit_unit_class']and(r['common_unit_start']is None or day>=r['common_unit_start'])
  all_dates=pa.array([date.fromisoformat(d)for d in dates]);all_natives=pa.array(pids,pa.int64());all_ids=pa.array(['SHARADAR:'+str(p)for p in pids]);parts=[];decoded=selected=0
  for part in manifest['parts']:
   p=Path(part['path']);stat=p.stat();assert stat.st_size==part['bytes']and sha(p)==part['sha256'];rel=str(p.relative_to(cfg['cache_root']));assert delivery['files'][rel]['sha256']==part['sha256'];parts.append({'path':str(p),'bytes':stat.st_size,'mtime_ns':stat.st_mtime_ns,'sha256':part['sha256']});pf=pq.ParquetFile(p,memory_map=False,pre_buffer=False)
   for batch in pf.iter_batches(columns=COLUMNS,batch_size=8192,use_threads=False):
    decoded+=len(batch);t=pa.Table.from_batches([batch]);t=t.filter(pc.is_in(t['native_security_id'],value_set=all_natives))
    if not len(t):continue
    ii=pc.index_in(t['native_security_id'],value_set=all_natives);jj=pc.index_in(t['date'],value_set=all_dates);assert ii.null_count==jj.null_count==0;i=ii.to_numpy(zero_copy_only=False);j=jj.to_numpy(zero_copy_only=False)
    assert len(np.unique(i*253+j))==len(t)and np.all(ordinals[i,j]==-1);assert pc.all(pc.equal(t['security_id'],pc.take(all_ids,ii))).as_py();assert t['published_at'].null_count==t['available_at'].null_count==len(t)
    for f,value in [('origin','REAL'),('unit_version',uc['unit_version']),('source_snapshot_id',manifest['source_snapshot_id']),('source_file_id',manifest['source_file_id'])]:assert pc.all(pc.equal(t[f],pa.scalar(value))).as_py()
    for f,key in [('bar_close_at','close'),('assumed_available_at','assumed_available_at')]:
     expected=pa.array([datetime.fromisoformat(r[key])for r in calendar],type=t.schema.field(f).type);assert pc.all(pc.equal(t[f],pc.take(expected,jj))).as_py()
    assert pc.all(pc.less_equal(t['assumed_available_at'],pa.scalar(datetime.fromisoformat(cfg['time_policy']['signal']),type=t.schema.field('assumed_available_at').type))).as_py()
    mask=t['field_issue_mask'].to_numpy(zero_copy_only=False)
    for f,bit in zip(FIELDS,range(5)):
     v=t[f].to_numpy(zero_copy_only=False);fm=256|512|(1<<bit)|(128 if f in ['open','high','low']else 0);ready=(mask&fm)==0;domain=np.isfinite(v)&(v>=0 if f=='volume'else v>0);assert np.array_equal(ready,t[f+'_purpose_quality_ready'].to_numpy(zero_copy_only=False))and np.array_equal(domain,t[f+'_finite_domain_ready'].to_numpy(zero_copy_only=False));matrices[f][i,j]=np.where(ready&domain&unit_ready[i,j],v,np.nan)
    ordinals[i,j]=t['parquet_physical_ordinal'].to_numpy(zero_copy_only=False);selected+=len(t)
  matrix_bytes=sum(a.nbytes for a in matrices.values())+ordinals.nbytes+unit_ready.nbytes;say({'stage':'CACHE_READ_COMPLETE','decoded':decoded,'selected_observations':selected,'matrix_bytes':matrix_bytes,'seconds':time.monotonic()-t0})
  actual={};node_stats=[]
  # Share immutable matrices; release long exact sums and node caches between source formulas.
  for sid in IDS:
   prod=Production(matrices,pids,pools);actual[sid]={p:prod.value(sid,p,252)for p in pools[-1]};node_stats.extend(x|{'source_id':sid}for x in prod.node_stats);del prod;gc.collect();say({'stage':'PRODUCTION_FORMULA','source_id':sid,'valid':sum(x is not None for x in actual[sid].values())})
  expected={};oracle_stats=[]
  for spec in cfg['specs']:
   sid=spec['source_id'].split(':')[-1];oracle=SourceASTOracle(matrices,pids,pools);expected[sid]=oracle.compute([spec],252)[sid];oracle_stats.extend(x|{'source_id':sid}for x in oracle.node_stats);del oracle;gc.collect();say({'stage':'ORACLE_FORMULA','source_id':sid,'valid':sum(x is not None for x in expected[sid].values())})
  outputs=[];issues=[];counts={};tol=cfg['operator_profile']['tol']
  for sid in IDS:
   valid=sum(x is not None for x in actual[sid].values());counter=Counter()
   for p in pools[-1]:
    a=actual[sid][p];b=expected[sid][p];af=None if a is None else float(a);bf=None if b is None else float(b);diff=None if af is None or bf is None else abs(af-bf);ok=(af is None)==(bf is None)and(diff is None or diff<=tol['atol']+tol['rtol']*abs(bf))
    if not ok:issues.append({'source_id':sid,'native':p,'actual':af,'expected':bf,'difference':diff})
    i=index[p];why=[];n=cfg['local_windows'][sid];start=253-n
    if a is None:
     if not unit_ready[i,start:].all():why.append('KNOWN_UNIT_OR_PRECOMMON_IN_POTENTIAL_WINDOW')
     if(ordinals[i,start:]<0).any():why.append('REQUIRED_OBSERVATION_MISSING_IN_POTENTIAL_WINDOW')
     if sid=='029'and any(p not in pool for pool in pools[-6:]):why.append('HISTORICAL_INTERMEDIATE_POOL_MEMBERSHIP_ABSENT')
     if not why:why.append('REQUIRED_DOMAIN_VARIANCE_OR_BRANCH_UNDEFINED')
    counter.update(why);meta=metadata[p];spec=next(x for x in cfg['specs']if x['source_id']=='FORMULAIC101:'+sid)
    outputs.append({'source_id':spec['source_id'],'source_version':spec['source_version'],'project_version':cfg['operator_profile']['version'],'return_version':cfg['operator_profile']['return_version'],'native_security_id':p,'security_id':'SHARADAR:'+str(p),'origin':'REAL','period_id':'2020-12-31','signal_available_at':cfg['time_policy']['signal'],'input_frequency':'daily','score_frequency':'daily','raw':af,'raw_exact_fraction':str(a)if isinstance(a,Fraction)else None,'independent_expected':bf,'oracle_abs_diff':diff,'oracle_pass':ok,'value_status':'INVALID'if a is None else'VALID','invalid_reasons':why,'full_denominator':2590,'valid_endpoint_denominator':valid,'endpoint_source_ordinal':None if ordinals[i,-1]<0 else int(ordinals[i,-1]),'paired_history':meta['venue_has_paired_history_events'],'transition_current':meta['transition_adjacent_session_uncertainty'],'known_at_status':meta['known_at_status'],'strict_known_at_proven':False,'not_total_wealth_return':True})
   counts[sid]={'full_denominator':2590,'valid':valid,'invalid_reason_counts':dict(counter)};say({'stage':'FORMULA_COMPLETE','source_id':sid,**counts[sid]})
  assert len(outputs)==20720 and len({(x['source_id'],x['native_security_id'])for x in outputs})==20720
  tracked=tracemalloc.get_traced_memory()[1];tracemalloc.stop();rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;prepare()
  for b in parts:
   st=Path(b['path']).stat();assert(st.st_size,st.st_mtime_ns)==(b['bytes'],b['mtime_ns'])
  table=pa.Table.from_pylist(outputs);pq.write_table(table,run/'raw_outputs.parquet',compression='zstd');(run/'raw_outputs.json').write_text(json.dumps(outputs,ensure_ascii=False,indent=2,allow_nan=False)+'\n');(run/'rank_node_denominators.json').write_text(json.dumps({'production':node_stats,'independent_AST':oracle_stats},ensure_ascii=False,indent=2)+'\n')
  result={'status':'PASS8_SCOPED_PROJECT_PRICE_RETURN_CASES_PENDING_CONTROLLER'if not issues else'ISSUES','actual_pid':os.getpid(),'outputs':20720,'counts':counts,'issues':issues,'guards_before_body':guards,'original_quote_source_reads':0,'cache_rows_decoded':decoded,'selected_observations':selected,'matrix_bytes':matrix_bytes,'metadata_baseline_RSS':baseline,'RSS':rss,'data_phase_python_peak':tracked,'active_plus_outputs_below128MiB':tracked+table.nbytes<=128*1024**2,'RSS_below1GiB':rss<=1024**3,'elapsed_seconds':time.monotonic()-t0,'future_labels_or_effects':0,'returns_scope':'explicit split-close price change, never total wealth'};(run/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(run/'input_bindings.json').write_text(json.dumps(parts,indent=2)+'\n');code=0 if not issues and result['active_plus_outputs_below128MiB']and result['RSS_below1GiB']else 2;(run/'exit.json').write_text(json.dumps({'actual_exit':code,'pid':os.getpid()})+'\n');say({'stage':'COMPLETE','issues':len(issues),'RSS':rss,'data_phase_python_peak':tracked,'exit':code})
 except BaseException as e:
  import traceback
  (run/'failure.txt').write_text(traceback.format_exc());(run/'exit.json').write_text(json.dumps({'actual_exit':1,'pid':os.getpid(),'error':repr(e)})+'\n');say({'stage':'FAILED','error':repr(e)});raise
 finally:log.close()
 if code:sys.exit(code)
if __name__=='__main__':main()
