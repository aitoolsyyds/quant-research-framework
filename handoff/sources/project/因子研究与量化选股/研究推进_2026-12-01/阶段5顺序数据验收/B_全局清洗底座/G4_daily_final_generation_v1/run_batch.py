"""Finite controller-authorized append; unchanged signed production modules only."""
from pathlib import Path
import sys,os,json,time,shutil,resource,traceback,platform,importlib.util
from datetime import datetime,timezone
from collections import Counter
H=Path(__file__).resolve().parent;S=H.parents[1];V=S/'全局公共清洗多表扩展_v3';CORE=S/'全局公共清洗有界扩展_v2'
sys.path.insert(0,str(V))
from common import atomic_json,read_json,digest,duckdb
from table_store import append_scope
from bounded_store import fixed_contract_hash,checked,whitelist
from configs import lookups
from source import ByteSource
from unified_reader import PublicReader
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
M=S.parents[1]/'中控/新中控接手_2026-12-01'
def save(name,obj):atomic_json(H/name,obj)
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=digest(p))
def event(name,**kw):
 x=dict(at_utc=datetime.now(timezone.utc).isoformat(),event=name,**kw)
 with (H/'operations.jsonl').open('a') as f:f.write(json.dumps(x,ensure_ascii=False,default=str)+'\n');f.flush();os.fsync(f.fileno())
 print(json.dumps(x,ensure_ascii=False,default=str),flush=True)
def main():
 if (H/'previous_generation.json').exists():raise RuntimeError('Existing attempt: inspect real checkpoint; no blind rerun')
 auths={t:read_json(M/('G4_daily_剩余全表运行授权_v1.json')) for t in ['daily']}
 roots={t:V/'production/tables'/t for t in auths};specs={t:read_json(r/'spec.json') for t,r in roots.items()};olds={t:read_json(r/'state.json') for t,r in roots.items()}
 original=read_json(V/'delivery_manifest.json');immutable=[]
 for x in original['files']:
  p=Path(x['path'])
  if p.suffix=='.py' or p==V/'production/catalog.json':
   assert p.stat().st_size==x['bytes'] and digest(p)==x['sha256'],str(p);immutable.append(bind(p))
 # Pin accepted lower-level code too, without changing/reconstructing contract hashes.
 for p in CORE.glob('*.py'):immutable.append(bind(p))
 backups=[];oldparts={};preflight={}
 for t,root in roots.items():
  a=auths[t];s=specs[t];old=olds[t];limits=a['resource_limits']
  assert a['status']=='CONTROLLER_APPROVED_RUN_SCOPE' and a['allowed_source_groups']==list(range(81,327))
  assert fixed_contract_hash(s)==a['data_contract_sha256'] and s['source_file_id']==a['source_file_id']
  assert old['status']=='PARTIAL' and old['committed_rows']==9953280 and len(old['committed_parts'])==53
  assert old['next_source_rg']==80 and old['next_source_offset']==122880
  archive=H/'previous_generation'/t;archive.mkdir(parents=True)
  for p in [root/'spec.json',root/'state.json',root/'catalog.json',V/'delivery_manifest.json',H.parent/'G4_production_batch2_v1/manifest.json',H.parent/'G4_production_batch2_v1/daily_generation.json',H.parent/'G4_production_batch2_v1/generation_lineage.json']:
   dest=archive/(('batch2_' if p.name=='manifest.json' else '')+p.name);shutil.copy2(p,dest);assert digest(p)==digest(dest)
   backups.append(dict(table=t,original=str(p),backup=bind(dest)))
  oldparts[t]=[]
  for part in old['committed_parts']:
   for k in ['facts','quality','errors','keys','qc']:oldparts[t].append(bind(checked(root,part[k],deep=True)))
   rec=(root/part['facts']['path']).with_name('receipt.json');assert read_json(rec)==part;oldparts[t].append(bind(rec))
  for k in ['global_key_flags','global_key_qc']:
   p=checked(root,old[k],deep=True);dest=archive/('old_'+p.name);shutil.copy2(p,dest);assert digest(p)==digest(dest)
   backups.append(dict(table=t,original=str(p),backup=bind(dest)))
  source=ByteSource(max_cache_bytes=limits['source_cache_bytes'],max_batch_bytes=limits['source_batch_byte_limit'],max_rg_encoded_bytes=limits['RG_estimate_limit'])
  f=source.bind(s);est=[dict(rg=i,rows=f.metadata.row_group(i).num_rows,estimate_bytes=f.metadata.row_group(i).total_byte_size) for i in a['allowed_source_groups']]
  assert sum(x['rows'] for x in est)==a['new_source_rows']
  assert max(x['estimate_bytes'] for x in est)<=limits['RG_estimate_limit']
  free=shutil.disk_usage(root).free;assert free>limits['qc_spill_limit_bytes']+8*1024**3
  preflight[t]=dict(authority=bind(M/('G4_daily_剩余全表运行授权_v1.json')),fixed_contract_hash=fixed_contract_hash(s),source_stat=dict(bytes=Path(s['source_path']).stat().st_size,mtime_ns=Path(s['source_path']).stat().st_mtime_ns),footer_rows=f.metadata.num_rows,footer_row_groups=f.metadata.num_row_groups,RGs=est,free_disk_bytes=free,limits=limits,source_body_reads=0,source_hash='inherited signed snapshot; not rehashed')
 save('previous_generation.json',dict(status='BACKED_UP_AND_HASH_VERIFIED_BEFORE_MUTATION',backups=backups,old_parts=oldparts,immutable_code_and_root=immutable,authority=bind(M/'G4_daily_剩余全表运行授权_v1.json'),old_manifest='Historical RG0 generation; batch2 manifest and generation lineage separately archived; new childstate binds this receipt, original shared manifest remains unchanged'))
 save('preflight.json',preflight)
 save('environment.json',dict(python=sys.version,executable=sys.executable,platform=platform.platform(),pyarrow=pa.__version__,duckdb=duckdb.__version__,reader=bind(V/'unified_reader.py'),runner=bind(__file__),resource_measurement='ru_maxrss observed macOS bytes; not enforced RSS cap'))
 # Reuse signed independent oracle for witnesses only, never production conversion expectations.
 op=S/'D_全局财报持仓合同/G6_pilot_independent_QA_v1/oracle.py'
 modspec=importlib.util.spec_from_file_location('batch_oracle',op);oracle=importlib.util.module_from_spec(modspec);sys.modules[modspec.name]=oracle;modspec.loader.exec_module(oracle)
 save('oracle_binding.json',bind(op));lookup=lookups()
 save('run_started.json',dict(pid=os.getpid(),at_utc=datetime.now(timezone.utc).isoformat(),tables=list(roots),RGs={t:auths[t]['allowed_source_groups'] for t in roots},command='PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '+str(Path(__file__).resolve())))
 results={};start=time.monotonic()
 for t,root in roots.items():
  s=specs[t];a=auths[t];lim=a['resource_limits'];old=olds[t]
  source=ByteSource(max_cache_bytes=lim['source_cache_bytes'],max_batch_bytes=lim['source_batch_byte_limit'],max_rg_encoded_bytes=lim['RG_estimate_limit'])
  metrics=Counter();groups={};samples=[];phase=time.monotonic()
  event('table_start',table=t,pid=os.getpid(),generation=a['generation'])
  def witness(raw,facts,quality,spec,rg,offset,ordinal,session):
   assert rg in a['allowed_source_groups'];n=len(raw);metrics['rows_seen']+=n;metrics['batches']+=1
   g=groups.setdefault(rg,dict(rows=0,batches=0));assert offset==g['rows'];g['rows']+=n;g['batches']+=1
   names=[f['name'] for f in spec['fields']]
   back=session.raw_cached(spec,[ordinal,ordinal+n-1],names)
   for f in spec['fields']:
    name=f['name'];assert back[name].to_pylist()==[raw[name][0].as_py(),raw[name][-1].as_py()]
    for i in [0,n//2,n-1]:
     res=oracle.evaluate(raw[name][i].as_py(),f)
     assert facts[name][i].as_py()==res.value and quality[name][i].as_py()==res.parse_code and quality['domain__'+name][i].as_py()==res.domain_mask,(t,rg,offset+i,name)
     metrics['oracle_value_parse_domain_positions']+=1
   metrics['raw_endpoint_cells']+=2*len(names)
   if offset==0:
    for i in [0,n//2,n-1]:
     samples.append(dict(table=t,rg=rg,ordinal=ordinal+i,source={k:raw[k][i].as_py() for k in names},normalized={k:facts[k][i].as_py() for k in names},native_security_id=facts['native_security_id'][i].as_py()))
   if g['rows']==spec['row_group_counts'][rg]:
    save(t+'_progress.json',dict(observed_RG=groups,generation_rows=metrics['rows_seen'],source_session=source.stats(),complete=False))
    event('RG_stream_complete',table=t,RG=rg,rows=g['rows'],generation_rows=metrics['rows_seen'],cache_peak=source.peak_bytes,rss_peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
  try:
   state=append_scope(root,s,source,lookup,run_scope=a,qc_memory_limit_bytes=lim['qc_memory_limit_bytes'],qc_spill_limit_bytes=lim['qc_spill_limit_bytes'],target_part_bytes=lim['target_part_bytes'],max_part_bytes=lim['max_part_bytes'],max_groups_per_part=8,witness=witness)
   assert state['committed_rows']==a['expected_total_committed_rows'] and state['status']=='COMPLETE' and state['authorized_scope_complete']
   assert state['committed_parts'][:len(old['committed_parts'])]==old['committed_parts'] and all(digest(b['path'])==b['sha256'] for b in oldparts[t])
   assert dict(source.reads)=={(t,i):1 for i in a['allowed_source_groups']} and metrics['rows_seen']==a['new_source_rows']
   assert all(digest(b['path'])==b['sha256'] for b in immutable)
   source.bind(s)
   save(t+'_source_session.json',source.stats());save(t+'_samples.json',samples)
   save(t+'_generation.json',dict(generation=a['generation'],old_rows=old['committed_rows'],new_rows=metrics['rows_seen'],prefix_rows=state['committed_rows'],old_parts=len(old['committed_parts']),total_parts=len(state['committed_parts']),source_RG_rows=groups,metrics=metrics,source_session=source.stats(),global_key_QC=read_json(root/state['global_key_qc']['path']),wall_seconds=time.monotonic()-phase,rss_peak_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
   results[t]=dict(status='BUILT_PENDING_PREFIX_READBACK',prefix_rows=state['committed_rows'],new_rows=metrics['rows_seen'])
   save('build_result.json',results);event('table_build_complete',table=t,rows=state['committed_rows'],parts=len(state['committed_parts']))
  except BaseException as e:
   save('failure.json',dict(table=t,error=str(e),traceback=traceback.format_exc(),source_session=source.stats(),metrics=metrics,state=bind(root/'state.json'),automatic_restart=False));raise
 save('build_complete.json',dict(status='PASS_AUTHORIZED_BATCH_BUILD_PENDING_OUTPUT_READBACK',tables=results,completed_source_RG0_80_reads=0,wall_seconds=time.monotonic()-start,code_unchanged=all(digest(b['path'])==b['sha256'] for b in immutable)))
 event('batch_build_complete',tables=list(results),wall_seconds=time.monotonic()-start)
if __name__=='__main__':
 try:main()
 except BaseException as e:
  save('exit.json',dict(code=1,error=str(e),at_utc=datetime.now(timezone.utc).isoformat()));raise
 save('exit.json',dict(code=0,at_utc=datetime.now(timezone.utc).isoformat()))
