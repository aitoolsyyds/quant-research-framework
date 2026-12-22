"""Whitelisted old-result certificate recheck only. No price/recurrence reader."""
from pathlib import Path
import sys,json,hashlib,os,time,resource,importlib.util,collections,gc
from fractions import Fraction as F
from datetime import datetime,timezone
sys.dont_write_bytecode=True
import pyarrow as pa
import pyarrow.parquet as pq
from guard import preflight
H=Path(__file__).resolve().parent

def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
def stamp(p):
 s=p.stat();return dict(dev=s.st_dev,inode=s.st_ino,bytes=s.st_size,mtime_ns=s.st_mtime_ns)
def main():
 if (H/'started.json').exists():raise ValueError('RUN_ALREADY_STARTED_NO_AUTOMATIC_REPLAY')
 t0=time.monotonic();c,a,r,meta,g=preflight();save('runtime_guard.json',g);pa.set_cpu_count(1);pa.set_io_thread_count(1)
 Q=Path(c['patch_manifest']['path']).parent;sys.path.insert(0,str(Q));spec=importlib.util.spec_from_file_location('ht20_pinned_patch',Q/'full_state.py');patch=importlib.util.module_from_spec(spec);spec.loader.exec_module(patch)
 old=Path(c['old_manifest']['path']).parent;spec=importlib.util.spec_from_file_location('ht20_old_domain',old/'public_review/phase_domain.py');old_domain=importlib.util.module_from_spec(spec);spec.loader.exec_module(old_domain)
 from phase_domain_v19 import certify as new_domain
 log=(H/'run.log').open('x',buffering=1)
 def say(x):line=json.dumps(x,ensure_ascii=False);print(line,flush=True);log.write(line+'\n')
 save('started.json',dict(PID=os.getpid(),at_utc=datetime.now(timezone.utc).isoformat(),command=[sys.executable,'-u',str(H/'run.py')],before_trace_guard=True));say(dict(stage='GUARD_PASS',PID=os.getpid(),allowed_files=2))
 resultrows=[];changes=[];ledger=[];domain_counts=collections.Counter();counters=collections.Counter();actual=0
 for ref in a['files']:
  p=Path(ref['path']);before=stamp(p);assert before['bytes']==ref['bytes'];assert ref['bytes']<=c['budgets']['JSON_active_file_bytes_max'];assert actual+ref['bytes']<=c['budgets']['old_result_total_read_bytes_cap'];say(dict(stage='READ_START',file=p.name,bytes=ref['bytes']))
  with p.open('rb')as f:raw=f.read(ref['bytes']+1)
  actual+=len(raw);assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256'];data=json.loads(raw);del raw
  assert data['kind']==('HT'if p.name.startswith('HT')else'MAMA')
  for row in data['outputs']:
   ordinal=row['ordinal']
   for name,values in row.items():
    if name=='ordinal':continue
    for component,value in enumerate(values):
     oldraw=value['raw'];z=dict(source_id='TALIB::'+name,native_security_id=108939,seed_start='2018-01-02',endpoint='2020-12-31',ordinal=ordinal,component=component,old_status=value['status'],old_float=None,new_float=None,old_integer=None,new_integer=None,interval_sha256=None,endpoint_lower_pass=None,endpoint_upper_pass=None,min_margin_diagnostic=None,input_file_sha256=ref['sha256'],comparison_basis='STORED_VALID_TRAJECTORY')
     if name=='HT_TRENDMODE':
      assert type(oldraw)is int and oldraw in (0,1)and value['status']=='CERTIFIED_INTEGER'and value['possible']==[oldraw]
      z.update(new_status=value['status'],old_integer=oldraw,new_integer=oldraw);counters['integers']+=1
     else:
      rec=value.get('interval');iv=patch.I(int(rec['lo']),int(rec['hi']))if rec is not None else None
      if rec:assert rec['scale_power2']==512
      new=patch.numeric(iv);z.update(old_float=oldraw,new_float=new['raw'],new_status=new['status'])
      if rec:
       l,u=iv.fractions();v=F.from_float(new['midpoint_diagnostic']);margins=[F(1,10**12)+F(1,10**10)*abs(x)-abs(v-x)for x in [l,u]]
       z.update(interval_sha256=hashlib.sha256(json.dumps(rec,sort_keys=True).encode()).hexdigest(),endpoint_lower_pass=margins[0]>=0,endpoint_upper_pass=margins[1]>=0,min_margin_diagnostic=float(min(margins)))
      counters['floats']+=1
      if new['raw']!=oldraw or new['status']!=value['status']:changes.append(dict(source_id=z['source_id'],ordinal=ordinal,component=component,old_status=value['status'],new_status=new['status'],old_raw=oldraw,new_raw=new['raw']))
     resultrows.append(z)
  if data['kind']=='HT':
   states=data['states'];sm={x['ordinal']:x['smoothed']for x in states}
   for s in states:
    n=s['phase_branch'].get('N');t=s['ordinal']
    if n is None:domain_counts['N_UNCERTIFIED_STORED_NO_SUBSTITUTE']+=1;continue
    if n in [0,1]:domain_counts['ANALYTIC_N0_OR1_NO_CYCLOTOMIC_CALL']+=1;continue
    window=[sm.get(t-j,dict(lo='0',hi='0',scale_power2=512))for j in range(n)]
    if any(x['lo']!=x['hi']for x in window):domain_counts['WINDOW_NOT_EXACT_STORED']+=1;continue
    w=[F(int(x['lo']),1<<x['scale_power2'])for x in window]
    for label,vv in [('sin',[v-w[-j%n]for j,v in enumerate(w)]),('cos',[v+w[-j%n]for j,v in enumerate(w)])]:
     oo=old_domain.certify(vv,n);nn=new_domain(vv,n);assert oo==nn
     domain_counts['MATCHED_'+label.upper()]+=1
  after=stamp(p);assert before==after;ledger.append(dict(**ref,read_calls=1,decodes=1,same_buffer_hash_decode=True,before=before,after=after));say(dict(stage='FILE_COMPLETE',file=p.name,cumulative_float_certificates=counters['floats'],cumulative_integers=counters['integers'],changes=len(changes),RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss));del data;gc.collect()
 assert counters['floats']==3527 and counters['integers']==693;assert actual==10833439
 # Exact missing-configuration identity comparison uses authorized/frozen metadata,
 # not a third real-result payload or a new availability calculation.
 oldconfig=meta['contract.json'];summary=meta['run_result.json'];assert summary['real_status_counts']['MISSING_REQUIRED_PREFIX']==20
 prefix=[]
 for native in oldconfig['fixed_IDs']:
  for cfg in oldconfig['state_starts']:
   for sid in a['existing_results_scope']['source_ids']:
    if native==108939 and cfg['start']=='2018-01-02':continue
    prefix.append(dict(source_id=sid,native_security_id=native,seed_version=cfg['version'],status='MISSING_REQUIRED_PREFIX',raw=None,comparison_basis='CONTROLLER_SIGNED_SCOPE_PLUS_FROZEN_V17_AGGREGATE_AND_CONTRACT_NOT_PERCASE_RESULT_REDECODE'))
 assert len(prefix)==20;save('missing_prefix_metadata_comparison.json',dict(rows=prefix,per_case_old_result_redecoded=False,aggregate_frozen_count=20,no_recurrence=True,limitation='Exact identities inherited from controller scope/oldconfig. No third real_results payload authorized, so not independently reread eacholdcase.'))
 schema=pa.schema([('source_id',pa.string()),('native_security_id',pa.int64()),('seed_start',pa.string()),('endpoint',pa.string()),('ordinal',pa.int32()),('component',pa.int8()),('old_status',pa.string()),('new_status',pa.string()),('old_float',pa.float64()),('new_float',pa.float64()),('old_integer',pa.int64()),('new_integer',pa.int64()),('interval_sha256',pa.string()),('endpoint_lower_pass',pa.bool_()),('endpoint_upper_pass',pa.bool_()),('min_margin_diagnostic',pa.float64()),('input_file_sha256',pa.string()),('comparison_basis',pa.string())]);tab=pa.Table.from_pylist(resultrows,schema=schema);pq.write_table(tab,H/'certificate_comparison_TYPED.parquet',compression='zstd');save('certificate_changes.json',changes);save('read_ledger.json',ledger)
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;assert rss<c['budgets']['RSS_cap_bytes'];outbytes=sum(p.stat().st_size for p in H.iterdir()if p.is_file());assert outbytes<c['budgets']['output_cap_bytes']
 result=dict(status='COMPLETE_EXISTING_INTERVAL_RECHECK_PENDING_CONTROLLER',actual_exit=0,PID=os.getpid(),elapsed_seconds=time.monotonic()-t0,RSS_Darwin_bytes=rss,old_trace_bytes=actual,old_trace_files=2,old_trace_decodes=2,float_certificates=3527,integer_outputs=693,prefix_missing_metadata=20,prefix_percase_result_redecode=False,typed_rows=tab.num_rows,changes=len(changes),domain_counts=dict(domain_counts),source_table_reads=0,price_packet_reads=0,V16_reads=0,recurrence_reruns=0,source_native_differences522_unchanged=True,controller_signoff=None,coverage_increment=0)
 save('run_result.json',result);say(dict(stage='COMPLETE',**result));log.close()
if __name__=='__main__':main()
