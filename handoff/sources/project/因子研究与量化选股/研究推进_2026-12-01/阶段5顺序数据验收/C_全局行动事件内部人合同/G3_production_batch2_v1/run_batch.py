"""Finite authorized orchestration only. Frozen A append_scope owns all conversion/storage."""
import hashlib,json,os,sys,time,traceback,resource,shutil,platform
from pathlib import Path
from datetime import datetime,timezone
from decimal import Decimal
D=Path(__file__).resolve().parent;STAGE=D.parent.parent;A=STAGE/'全局公共清洗多表扩展_v3';ROOT=STAGE.parents[2];CONTROL=ROOT/'因子研究与量化选股/中控/新中控接手_2026-12-01'
sys.path.insert(0,str(A))
from configs import lookups
from source import ByteSource
from table_store import append_scope
from bounded_store import fixed_contract_hash
import pyarrow as pa
import pyarrow.parquet as pq
from legacy import duckdb

def read(p):return json.loads(p.read_text())
def now():return datetime.now(timezone.utc).isoformat()
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def binding(p):s=p.stat();return {'path':str(p),'bytes':s.st_size,'mtime_ns':s.st_mtime_ns,'sha256':sha(p)}
def write(p,x):
 tmp=p.with_suffix(p.suffix+'.tmp');tmp.write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n');tmp.replace(p)
def event(name,**kw):
 x={'at':now(),'event':name,**kw}
 with (D/'operations.jsonl').open('a') as f:f.write(json.dumps(x,ensure_ascii=False,default=str)+'\n');f.flush();os.fsync(f.fileno())
 print(json.dumps(x,ensure_ascii=False,default=str),flush=True)
def checked(root,ref):
 p=(root/ref['path']).resolve();assert p.is_relative_to(root.resolve())
 b=binding(p);assert all(b[k]==ref[k] for k in ['bytes','mtime_ns','sha256']);return b

def main():
 if (D/'started.json').exists():raise RuntimeError('existing attempt;never automatically replay source streams')
 scope=read(D/'scope.json');pre=[];old={};auths={};sharedpaths=list(A.glob('*.py'))+[A/'production/catalog.json',A/'delivery_manifest.json',A/'input_manifest.json']
 for name in ['bounded_store.py','bounded_kernel.py','source.py','key_qc.py','legacy.py']:
  sharedpaths.append(STAGE/'全局公共清洗有界扩展_v2'/name)
 sharedbefore=[binding(p) for p in sharedpaths];write(D/'shared_bindings_before.json',sharedbefore)
 backup=D/'backups';backup.mkdir(exist_ok=True)
 for p in [A/'delivery_manifest.json',A/'input_manifest.json',A/'production/catalog.json']:
  shutil.copy2(p,backup/('v3_'+('root_catalog.json' if p.name=='catalog.json' else p.name)))
 shutil.copy2(CONTROL/'G3_G4第二批派发范围_v1.json',backup/'controller_dispatch_scope.json')
 shutil.copy2(D/'scope.json',backup/'own_scope.json')
 for name in ['generation_manifest.json','table_generation_bindings.json']:
  shutil.copy2(D.parent/'G3_production_batch1_v1'/name,backup/('batch1_'+name))
 for item in scope['tables']:
  t=item['table'];assert t=='insiders';root=A/'production/tables'/t;s=read(root/'spec.json');st=read(root/'state.json');auth=read(Path(item['authorization']));limits=auth['resource_limits'];groups=auth['allowed_source_groups']
  assert groups==item['RGs'] and auth['new_source_rows']==item['new_rows'] and 0 not in groups
  assert fixed_contract_hash(s)==auth['data_contract_sha256'] and s['source_file_id']==auth['source_file_id']
  assert st['authorized_scope_complete'] and st['committed_rows']==scope['expected_old_rows'] and st['status']=='PARTIAL' and len(st['committed_parts'])==8
  assert auth['status']=='CONTROLLER_APPROVED_RUN_SCOPE'
  assert (s['source_bytes'],s['source_mtime_ns'])==(Path(s['source_path']).stat().st_size,Path(s['source_path']).stat().st_mtime_ns)
  source=ByteSource(max_cache_bytes=limits['source_cache_bytes'],max_batch_bytes=limits['source_batch_byte_limit'],max_rg_encoded_bytes=limits['RG_estimate_limit'])
  footer=source.bind(s);assert sum(footer.metadata.row_group(i).num_rows for i in groups)==item['new_rows']
  assert all(footer.metadata.row_group(i).total_byte_size<=limits['RG_estimate_limit'] for i in groups)
  b=backup/t;b.mkdir(exist_ok=True)
  for n in ['spec.json','state.json','catalog.json']:shutil.copy2(root/n,b/n)
  shutil.copy2(item['authorization'],b/'run_authorization.json')
  binds=[]
  for p in st['committed_parts']:
   for k in ['facts','quality','errors','keys','qc']:binds.append(checked(root,p[k]))
   receipt=root/'attempts'/p['part_id']/'receipt.json';assert read(receipt)==p;binds.append(binding(receipt))
  old[t]={'state':st,'spec':s,'parts_bindings':binds,'spec_binding':binding(root/'spec.json'),'source_stat':{'bytes':Path(s['source_path']).stat().st_size,'mtime_ns':Path(s['source_path']).stat().st_mtime_ns}};auths[t]=auth
  pre.append({'table':t,'allowed_groups':groups,'new_rows':item['new_rows'],'old_rows':scope['expected_old_rows'],'fixed_contract_hash':fixed_contract_hash(s),'source_body_reads_preflight':0,'RG_decode_estimate_max':max(footer.metadata.row_group(i).total_byte_size for i in groups),'limits':limits,'authorization_binding':binding(Path(item['authorization']))})
 disk_free=shutil.disk_usage(D).free
 assert disk_free>auths['insiders']['resource_limits']['qc_spill_limit_bytes']+10*1024**3,'need8GiBspill+8GiBderived+2GiBreserve'
 write(D/'preflight.json',{'status':'PASS_METADATA_ONLY','tables':pre,'disk_free_bytes':disk_free,'required_spill_plus_output_reserve_bytes':auths['insiders']['resource_limits']['qc_spill_limit_bytes']+10*1024**3,'environment':{'python':sys.version,'pyarrow':pa.__version__,'duckdb':duckdb.__version__,'platform':platform.platform()},'source_body_reads':0})
 write(D/'old_part_bindings.json',{t:o['parts_bindings'] for t,o in old.items()})
 write(D/'started.json',{'pid':os.getpid(),'at':now(),'scope':'G3_insiders_Batch2 only','authorized_tables':list(old),'no_automatic_restart':True});start=time.monotonic();results={};lookup=lookups()
 for t,initial in old.items():
  s=initial['spec'];root=A/'production/tables'/t;auth=auths[t];lim=auth['resource_limits'];source=ByteSource(max_cache_bytes=lim['source_cache_bytes'],max_batch_bytes=lim['source_batch_byte_limit'],max_rg_encoded_bytes=lim['RG_estimate_limit']);metrics={'rows':0,'batches':0,'independent_decimal_sample_positions':0,'raw_cached_endpoint_cells':0};rgrows={};sampleparse={};witnesses=[];last_rg=None
  event('table_start',table=t,allowed_RG=auth['allowed_source_groups'],new_rows=auth['new_source_rows'])
  def witness(raw,facts,quality,spec,rg,offset,ordinal,session):
   nonlocal last_rg
   assert rg in auth['allowed_source_groups'] and rg!=0
   if last_rg is not None and rg!=last_rg:event('source_RG_completed',table=t,RG=last_rg,rows=rgrows[last_rg],elapsed_seconds=round(time.monotonic()-start,2))
   last_rg=rg;rgrows[rg]=rgrows.get(rg,0)+len(raw);metrics['rows']+=len(raw);metrics['batches']+=1
   assert facts['parquet_physical_ordinal'].to_pylist()==list(range(ordinal,ordinal+len(raw))) and facts['source_row_offset'].to_pylist()==list(range(offset,offset+len(raw)))
   cached=session.raw_cached(spec,[ordinal,ordinal+len(raw)-1],[f['name'] for f in spec['fields']])
   for f in spec['fields']:assert cached[f['name']].to_pylist()==[raw[f['name']][0].as_py(),raw[f['name']][-1].as_py()]
   metrics['raw_cached_endpoint_cells']+=2*len(spec['fields'])
   for f in spec['fields']:
    if f['kind']!='decimal':continue
    for i in sorted({0,len(raw)//2,len(raw)-1}):
     v=facts[f['name']][i].as_py();code=quality[f['name']][i].as_py();token=raw[f['name']][i].as_py();sampleparse[str(code)]=sampleparse.get(str(code),0)+1
     if code==0:
      d=Decimal(token);a=d.as_tuple();assert v==Decimal((a.sign,a.digits,a.exponent+f['scale_power10'])),(t,f['name'],ordinal+i)
     elif token in [None,'']:assert v is None
     metrics['independent_decimal_sample_positions']+=1
   witnesses.append({'rg':rg,'offset':offset,'rows':len(raw),'ordinal_start':ordinal})
   write(D/'progress.json',{'status':'RUNNING','table':t,'new_rows_observed':metrics['rows'],'RG_rows':rgrows,'completed_tables':list(results),'elapsed_seconds':time.monotonic()-start,'source_session':source.stats()})
  try:
   for b in sharedbefore:assert binding(Path(b['path']))==b,'shared code/root metadata drift before table'
   assert read(root/'state.json')==initial['state'] and binding(root/'spec.json')==initial['spec_binding']
   result=append_scope(root,s,source,lookup,run_scope=auth,qc_memory_limit_bytes=lim['qc_memory_limit_bytes'],qc_spill_limit_bytes=lim['qc_spill_limit_bytes'],target_part_bytes=lim['target_part_bytes'],max_part_bytes=lim['max_part_bytes'],witness=witness)
   if last_rg is not None:event('source_RG_completed',table=t,RG=last_rg,rows=rgrows[last_rg],elapsed_seconds=round(time.monotonic()-start,2))
   assert dict(source.reads)=={(t,g):1 for g in auth['allowed_source_groups']}
   assert metrics['rows']==auth['new_source_rows'] and result['committed_rows']==scope['expected_old_rows']+auth['new_source_rows']==auth['expected_total_committed_rows'] and result['authorized_scope_complete']
   assert result['committed_parts'][:len(initial['state']['committed_parts'])]==initial['state']['committed_parts']
   for b in initial['parts_bindings']:assert binding(Path(b['path']))==b,'old part changed'
   assert binding(root/'spec.json')==initial['spec_binding']
   expected='COMPLETE' if result['committed_rows']==s['source_rows'] else 'PARTIAL';assert result['status']==expected
   write(D/(t+'_batch_witnesses.json'),witnesses)
   results[t]={'status':result['status'],'new_rows':metrics['rows'],'committed_rows':result['committed_rows'],'source_rows':s['source_rows'],'source_RG_streams':{str(k):v for k,v in source.reads.items()},'source_session':source.stats(),'metrics':metrics,'sample_parse_status_counts':sampleparse,'old_parts_unchanged':True,'new_parts':len(result['committed_parts'])-len(initial['state']['committed_parts']),'state_path':str(root/'state.json'),'state_sha256':sha(root/'state.json'),'table_catalog_sha256':sha(root/'catalog.json'),'spec_unchanged':True,'key_QC':read(root/result['global_key_qc']['path']),'limits':lim}
   write(D/(t+'_run_result.json'),results[t]);event('table_complete',table=t,status=expected,committed_rows=result['committed_rows'],new_parts=results[t]['new_parts'])
  except BaseException as exc:
   write(D/'failure.json',{'at':now(),'table':t,'error':str(exc),'traceback':traceback.format_exc(),'completed_tables':list(results),'source_session':source.stats(),'no_restart':True});event('table_failed',table=t,error=str(exc));raise
 sharedafter=[binding(p) for p in sharedpaths];write(D/'shared_bindings_after.json',sharedafter);assert sharedafter==sharedbefore
 write(D/'run_result.json',{'status':'PASS_AUTHORIZED_BATCH_EXECUTION_PENDING_POSTCHECK','tables':results,'new_rows':sum(v['new_rows'] for v in results.values()),'source_RG_streams_total':sum(len(v['source_RG_streams']) for v in results.values()),'RG0_to_8_reads':0,'all_old_parts_unchanged':True,'shared_code_root_catalog_unchanged':True,'wall_seconds':time.monotonic()-start,'not_benchmark':True,'process_peak_rss_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'cache_budget_is_not_RSS_cap':True,'pid':os.getpid(),'exit':0});write(D/'progress.json',{'status':'COMPLETE_AUTHORIZED_BATCH_ONLY','completed_tables':list(results),'next_RG_authorized':False});event('authorized_batch_complete',new_rows=sum(v['new_rows'] for v in results.values()),seconds=round(time.monotonic()-start,2))
if __name__=='__main__':main()
