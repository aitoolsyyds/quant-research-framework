"""Committed output readback only. No original source body reads."""
from pathlib import Path
import sys,json,os,time,resource,subprocess,importlib.util
from collections import Counter
from datetime import datetime,timezone
import numpy as np
H=Path(__file__).resolve().parent;S=H.parents[1];V=S/'全局公共清洗多表扩展_v3';sys.path.insert(0,str(V))
from common import atomic_json,read_json,digest
from bounded_store import checked
from unified_reader import PublicReader
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
def save(n,x):atomic_json(H/n,x)
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=digest(p))
def main():
 save('verification_started.json',dict(pid=os.getpid(),at_utc=datetime.now(timezone.utc).isoformat(),command='PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '+str(Path(__file__).resolve())))
 assert read_json(H/'exit.json')['code']==0 and (H/'build_complete.json').exists()
 prior=read_json(H/'previous_generation.json');reader=PublicReader(V/'production');reports={};allrefs=[];start=time.monotonic()
 op=S/'D_全局财报持仓合同/G6_pilot_independent_QA_v1/oracle.py'
 m=importlib.util.spec_from_file_location('verify_oracle',op);oracle=importlib.util.module_from_spec(m);sys.modules[m.name]=oracle;m.loader.exec_module(oracle)
 for t in ['daily','funds']:
  root=V/'production/tables'/t;spec=read_json(root/'spec.json');state=read_json(root/'state.json');total=state['committed_rows'];names=[f['name'] for f in spec['fields']]
  assert total==(9953280 if t=='daily' else 15947859) and state['status']==('PARTIAL' if t=='daily' else 'COMPLETE') and state['authorized_scope_complete']
  bindings=[];per_rg=Counter();expected_pos=0;aggregate={};quality={};read_rows=0;errors=0;fact_bytes=0;output_samples=0;identity=Counter();rowmasks=Counter();types={}
  for p in state['committed_parts']:
   assert p['ordinal_min']==expected_pos and p['ordinal_max']==expected_pos+p['rows']-1
   for r in p['source_ranges']:
    assert r['ordinal_start']==expected_pos and r['rg'] in range(81 if t=='daily' else spec['source_row_groups']) and r['offset']==per_rg[r['rg']]
    per_rg[r['rg']]+=r['rows'];expected_pos+=r['rows']
   for k in ['facts','quality','errors','keys','qc']:
    path=checked(root,p[k],deep=True);bindings.append(bind(path))
    if k!='qc':assert pq.ParquetFile(path).metadata.num_rows==(p['rows'] if k!='errors' else pq.ParquetFile(path).metadata.num_rows)
   rec=(root/p['facts']['path']).with_name('receipt.json');assert read_json(rec)==p;bindings.append(bind(rec))
   qc=read_json(root/p['qc']['path'])
   for f,c in qc.items():aggregate.setdefault(f,Counter()).update(c)
   qpath=root/p['quality']['path'];pos=p['ordinal_min']
   for b in pq.ParquetFile(qpath).iter_batches(batch_size=8192,use_threads=False):
    q=pa.Table.from_batches([b]);n=len(q);assert q['parquet_physical_ordinal'].to_pylist()==list(range(pos,pos+n));pos+=n
    for k in q.column_names:
     if k=='parquet_physical_ordinal':continue
     quality.setdefault(k,Counter()).update({str(v['values']):v['counts'] for v in pc.value_counts(q[k]).to_pylist()})
   errors+=pq.ParquetFile(root/p['errors']['path']).metadata.num_rows
  assert expected_pos==total and all(per_rg[i]==spec['row_group_counts'][i] for i in range(81 if t=='daily' else spec['source_row_groups']))
  # All source positions contiguous and preserved, old parts are exactly same bytes.
  assert all(digest(b['path'])==b['sha256'] for b in prior['old_parts'][t])
  for b in prior['backups']:
   if b['table']==t and Path(b['original']).name=='spec.json':assert digest(root/'spec.json')==b['backup']['sha256']
  # True public consumer rejects incomplete table in normal complete_facts route.
  if t=='daily':
   try:
    next(reader.iter_facts(t,['ticker'],max_total_rows=total,max_total_bytes=2**30))
   except RuntimeError as e:
    assert 'PARTIAL' in str(e);rejected=str(e)
   else:raise AssertionError('PARTIAL table erroneously opened as complete')
  else:rejected=None # Complete route is exercised through full readback below.
  sample_by_ord={x['ordinal']:x for x in read_json(H/(t+'_samples.json'))}
  extra=['parquet_physical_ordinal','source_row_group','source_row_offset','native_security_id','native_key_state','ordinary_pool_membership','public_date','row_issue_mask','published_at','available_at','assumed_available_at','csv_logical_ordinal','source_snapshot_id','source_file_id','source_table']
  numeric={f['name']:Counter() for f in spec['fields'] if f['kind']=='decimal'}
  for batch in reader.iter_facts(t,names+extra,purpose=('committed_partial_data_qa' if t=='daily' else 'complete_facts'),max_batch_rows=8192,max_batch_bytes=16*1024**2,max_total_rows=total,max_total_bytes=16*1024**3):
   n=len(batch);ords=batch['parquet_physical_ordinal'].to_pylist();assert ords==list(range(read_rows,read_rows+n))
   assert batch.schema.metadata[b'status']==state['status'].encode() and batch.schema.metadata[b'global_table_complete']==str(t=='funds').encode()
   for k in ['published_at','available_at','assumed_available_at','ordinary_pool_membership','public_date','csv_logical_ordinal']:assert batch[k].null_count==n
   assert set(batch['source_table'].to_pylist())=={t} and set(batch['source_file_id'].to_pylist())=={spec['source_file_id']}
   ordinal=np.arange(read_rows,read_rows+n);prefix=np.cumsum([0]+spec['row_group_counts']);rg_index=np.searchsorted(prefix,ordinal,side='right')-1;assert batch['source_row_group'].to_pylist()==rg_index.tolist() and batch['source_row_offset'].to_pylist()==(ordinal-prefix[rg_index]).tolist()
   for f in spec['fields']:
    if f['kind']=='decimal':
     v=batch[f['name']];assert v.type==pa.decimal256(76,18)
     numeric[f['name']]['observed_numeric_zero']+=pc.sum(pc.cast(pc.fill_null(pc.equal(v,0),False),pa.int64())).as_py()
     numeric[f['name']]['observed_numeric_negative']+=pc.sum(pc.cast(pc.fill_null(pc.less(v,0),False),pa.int64())).as_py()
   for k,counter in [('native_key_state',identity),('row_issue_mask',rowmasks)]:counter.update({str(v['values']):v['counts'] for v in pc.value_counts(batch[k]).to_pylist()})
   hits=[(i,sample_by_ord[o]) for i,o in enumerate(ords) if o in sample_by_ord]
   for i,s in hits:
    for f in spec['fields']:assert batch[f['name']][i].as_py()==oracle.evaluate(s['source'][f['name']],f).value;output_samples+=1
    assert batch['native_security_id'][i].as_py()==s['native_security_id']
   read_rows+=n;fact_bytes+=batch.get_total_buffer_size()
  assert read_rows==total and output_samples==(64 if t=='daily' else 113)*3*10
  for f in spec['fields']:
   name=f['name'];assert sum(quality[name].values())==total
   for i,code in enumerate(oracle.CODES):assert quality[name].get(str(i),0)==aggregate[name].get(code,0),(t,name,code)
   assert aggregate[name]['rows']==total
   assert sum(n for code,n in quality['domain__'+name].items() if code!='0')==aggregate[name]['domain_violation_rows']
   if f['kind']=='decimal':
    for k,v in numeric[name].items():assert aggregate[name].get(k,0)==v
  assert errors==sum(sum(c.get(code,0) for code in oracle.CODES[4:]) for c in aggregate.values()) # domains all empty on these20 fields
  kqc=read_json(root/state['global_key_qc']['path']);assert kqc['committed_rows']==kqc['unique_source_ordinals']==total
  assert kqc['ordinal_min']==0 and kqc['ordinal_max']==total-1 and kqc['full_source_global_key_acceptance']==(t=='funds')
  assert kqc['memory_limit_bytes']==1024**3 and kqc['spill_limit_bytes']==8*1024**3
  for k in ['global_key_flags','global_key_qc']:bindings.append(bind(checked(root,state[k],deep=True)))
  for name in ['spec.json','state.json','catalog.json']:bindings.append(bind(root/name))
  for p in (root/'run_scopes').glob('*.json'):bindings.append(bind(p))
  save(t+'_full_prefix_field_QC.json',{f:dict(c) for f,c in aggregate.items()})
  save(t+'_full_prefix_quality_counts.json',{f:dict(c) for f,c in quality.items()})
  reports[t]=dict(status='PASS_AUTHORIZED_PREFIX_PRODUCTION_AND_READBACK',prefix_rows=total,new_rows=(7864320 if t=='daily' else 13858899),source_fields=10,full_prefix_field_cells=total*10,source_RG_rows=dict(per_rg),physical_ordinal_min=0,physical_ordinal_max=total-1,rows_dropped=0,committed_parts=len(state['committed_parts']),old_parts_unchanged=True,full_readback_rows=read_rows,readback_buffer_bytes=fact_bytes,output_sample_cells_independently_checked=output_samples,parse_and_domain_counts_match=True,error_sidecar_rows=errors,keyQC=kqc,native_states=dict(identity),row_issue_masks=dict(rowmasks),complete_read_rejection=rejected,actual_assumed_timestamps_all_null=True,completed_source_RG0_16_reads_this_generation=0,remaining_rows=spec['source_rows']-total,bindings=bindings)
  save(t+'_verification.json',reports[t]);allrefs+=bindings
 for b in prior['immutable_code_and_root']:assert digest(b['path'])==b['sha256']
 save('verification_result.json',dict(status='PASS_TWO_AUTHORIZED_BATCHES_PENDING_CONTROLLER',tables=reports,production_scope='dailyRG17..80;fundsRG17..129;RG0..16 reused unchanged',total_new_rows=21723219,total_prefix_rows=25901139,field_cells_read_back=259011390,source_body_reads_verification=0,source_unit_and_adjustment_contract='only daily ev and marketcap power6 USD; funds prices unchanged distinct bases and volume numeric',shared_code_and_root_catalog_unchanged=True,wall_seconds=time.monotonic()-start,rss_peak_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,controller_signoff=None,stage5_signoff=None))
 pid=read_json(H/'run_started.json')['pid'];p=subprocess.run(['ps','-p',str(pid),'-o','pid=,ppid=,etime=,command='],capture_output=True,text=True)
 save('owned_process_check.json',dict(pid=pid,ps_returncode=p.returncode,stdout=p.stdout,stderr=p.stderr,method='exact recorded PID ps query',active=False if p.returncode==1 else 'inspect',exec_session=18688,build_exit_code=0))
 assert p.returncode==1
 print(json.dumps(dict(status='PASS_PREFIX_READBACK',tables=list(reports),prefix_rows=25901139,sample_cells=5310,source_body_reads=0)))
if __name__=='__main__':
 try:main()
 except BaseException as e:
  import traceback
  save('verification_failure.json',dict(error=str(e),traceback=traceback.format_exc(),source_body_reads=0));raise
