"""Committed typed data/QC only. Never opens original source body."""
import hashlib,json,sys
from pathlib import Path
from collections import Counter,defaultdict
import numpy as np
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
D=Path(__file__).resolve().parent;STAGE=D.parent.parent;A=STAGE/'全局公共清洗多表扩展_v3';OLD=STAGE/'全局公共清洗有界扩展_v2'
sys.path.insert(0,str(A))
from common import CODES
from bounded_store import iter_facts
from source import ByteSource

def read(p):return json.loads(p.read_text())
def write(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n')
def bound(p):s=p.stat();return {'path':str(p),'bytes':s.st_size,'mtime_ns':s.st_mtime_ns,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
def checkref(root,ref):
 p=(root/ref['path']).resolve();assert p.is_relative_to(root.resolve());b=bound(p);assert all(b[k]==ref[k] for k in ['bytes','mtime_ns','sha256']);return b
# Guard any accidental source execution in the metadata/reader checks below.
def prohibited(*a,**kw):raise RuntimeError('original source streams prohibited in postcheck')
ByteSource.iter_group=prohibited
r=read(D/'run_result.json');results={};postbindings=[];initial=read(D/'old_part_bindings.json')
for t,run in r['tables'].items():
 root=A/'production/tables'/t;s=read(root/'spec.json');state=read(root/'state.json');cat=read(root/'catalog.json');n=state['committed_rows'];expected=0;qc_total={f['name']:Counter() for f in s['fields']};error_actual=Counter();error_expected=Counter();context=Counter();partinfo=[];keyordinal=0;flags=Counter()
 assert n==run['committed_rows'] and state['status']==cat['tables'][t]['status']==run['status']
 baseline_path=D/'backups/batch1_insiders_postcheck.json';signed=read(D/'backups/batch1_generation_manifest.json');oldref=next(f for f in signed['files'] if Path(f['path']).name==t+'_postcheck.json');assert bound(baseline_path)['sha256']==oldref['sha256'];baseline=read(baseline_path);oldstate=read(D/'backups'/t/'state.json');old_ids={v['part_id'] for v in oldstate['committed_parts']};oldrows=oldstate['committed_rows'];context.update(baseline['context_counts'])
 before_state=bound(root/'state.json')
 for b in initial[t]:assert bound(Path(b['path']))==b
 assert read(root/'spec.json')==read(D/'backups'/t/'spec.json')
 for part in state['committed_parts']:
  refs={k:checkref(root,part[k]) for k in ['facts','quality','errors','keys','qc']};postbindings.extend(refs.values());receipt=root/'attempts'/part['part_id']/'receipt.json';assert read(receipt)==part;postbindings.append(bound(receipt));qc=read(root/part['qc']['path'])
  for name,v in qc.items():qc_total[name].update(v)
  ranges=part['source_ranges'];position=part['ordinal_min']
  for rg in ranges:
   assert rg['ordinal_start']==position==sum(s['row_group_counts'][:rg['rg']])+rg['offset'];position+=rg['rows']
  assert position==part['ordinal_max']+1 and part['rows']==position-part['ordinal_min']
  if part['part_id'] in old_ids:
   assert part['ordinal_min']==expected;expected+=part['rows'];keyordinal+=part['rows'];partinfo.append({'part_id':part['part_id'],'rows':part['rows'],'ordinal_min':part['ordinal_min'],'ordinal_max':part['ordinal_max'],'facts_arrow_bytes':part['facts_arrow_bytes'],'under_part_budget':part['facts_arrow_bytes']<=run['limits']['max_part_bytes'],'coverage_proof':'reused signed batch1 fullprefix proof + unchangedpart binding;no old facts/quality/keys/error body decode in postcheck'});continue
  # Both typed streams have aligned part batch sizes and no drops.
  facts_cols=['parquet_physical_ordinal','source_row_group','source_row_offset','row_issue_mask','native_security_id','candidate_native_security_id','ordinary_pool_membership','public_date']+[f['name'] for f in s['fields'] if f['kind']=='decimal']
  observed={f['name']:Counter() for f in s['fields']};partrows=0;range_index=0;range_used=0
  with pq.ParquetFile(root/part['facts']['path'],pre_buffer=False) as fp,pq.ParquetFile(root/part['quality']['path'],pre_buffer=False) as qp:
   fi=fp.iter_batches(columns=facts_cols,batch_size=8192,use_threads=False);qi=qp.iter_batches(batch_size=8192,use_threads=False)
   for fb in fi:
    qb=next(qi);assert len(fb)==len(qb);f=pa.Table.from_batches([fb]);q=pa.Table.from_batches([qb]);ids=f['parquet_physical_ordinal'].to_numpy();assert np.array_equal(ids,np.arange(expected,expected+len(f))) and np.array_equal(q['parquet_physical_ordinal'].to_numpy(),ids)
    # Locate using frozen source footer row counts; no source read.
    prefix=np.cumsum([0]+s['row_group_counts']);rg=np.searchsorted(prefix,ids,side='right')-1;assert np.array_equal(f['source_row_group'].to_numpy(),rg) and np.array_equal(f['source_row_offset'].to_numpy(),ids-prefix[rg])
    assert f['native_security_id'].null_count==f['candidate_native_security_id'].null_count==f['ordinary_pool_membership'].null_count==f['public_date'].null_count==len(f)
    expectedmask=np.full(len(f),1|4,dtype=np.uint32)
    for index,field in enumerate(s['fields']):
     name=field['name'];codes=q[name].to_numpy();domain=q['domain__'+name].to_numpy();hist=np.bincount(codes,minlength=13)
     for code,label in CODES.items():observed[name][label]+=int(hist[code]);error_expected[index,code]+=int(hist[code]) if code>=4 else 0
     observed[name]['rows']+=len(f);observed[name]['domain_violation_rows']+=int(np.count_nonzero(domain));expectedmask[(codes>=4)&(codes!=10)]|=2;expectedmask[domain!=0]|=512
     for bit,code in [(1,1000),(2,1001),(4,1002),(8,1003)]:error_expected[index,code]+=int(np.count_nonzero(domain&bit))
     if field['kind']=='decimal':
      observed[name]['observed_numeric_zero']+=int(pc.sum(pc.cast(pc.fill_null(pc.equal(f[name],0),False),pa.int64())).as_py() or 0);observed[name]['observed_numeric_negative']+=int(pc.sum(pc.cast(pc.fill_null(pc.less(f[name],0),False),pa.int64())).as_py() or 0)
    for name in [v for v in q.column_names if v.startswith('context__')]:
     field,label=name.removeprefix('context__').split('__',1);values=q[name].to_numpy();assert np.isin(values,[0,1]).all();count=int(values.sum());observed[field][label]+=count;context[label]+=count
     if t=='actions':code=2001 if label=='ROLE_SPECIFIC_NO_GLOBAL_CONVERSION' else 2002;bit=2048
     elif t=='events':code=2003;bit=4096
     else:code=2004;bit=2048
     error_expected[next(i for i,v in enumerate(s['fields']) if v['name']==field),code]+=count;expectedmask[values!=0]|=bit
    assert np.array_equal(f['row_issue_mask'].to_numpy(),expectedmask)
    expected+=len(f);partrows+=len(f)
   assert next(qi,None) is None
  assert partrows==part['rows']
  for name,counts in observed.items():
   for label,count in counts.items():assert qc[name].get(label,0)==count,(t,name,label,qc[name].get(label),count)
  with pq.ParquetFile(root/part['keys']['path']) as kf:
   for kb in kf.iter_batches(columns=['parquet_physical_ordinal'],batch_size=32768,use_threads=False):
    vals=kb.column(0).to_numpy();assert np.array_equal(vals,np.arange(keyordinal,keyordinal+len(vals)));keyordinal+=len(vals)
  with pq.ParquetFile(root/part['errors']['path']) as ef:
   for eb in ef.iter_batches(batch_size=32768,use_threads=False):
    ed=eb.to_pydict();assert all(part['ordinal_min']<=v<=part['ordinal_max'] for v in ed['parquet_physical_ordinal']);error_actual.update(zip(ed['field_index'],ed['code']))
  partinfo.append({'part_id':part['part_id'],'rows':part['rows'],'ordinal_min':part['ordinal_min'],'ordinal_max':part['ordinal_max'],'facts_arrow_bytes':part['facts_arrow_bytes'],'under_part_budget':part['facts_arrow_bytes']<=run['limits']['max_part_bytes']})
 assert expected==keyordinal==n and +error_actual==+error_expected
 kq=read(root/state['global_key_qc']['path']);assert kq['committed_rows']==kq['unique_source_ordinals']==n and kq['ordinal_min']==0 and kq['ordinal_max']==n-1
 assert kq['memory_limit_bytes']==run['limits']['qc_memory_limit_bytes'] and kq['spill_limit_bytes']==run['limits']['qc_spill_limit_bytes']
 for k in ['global_key_flags','global_key_qc']:postbindings.append(checkref(root,state[k]))
 with pq.ParquetFile(root/state['global_key_flags']['path']) as gf:
  for b in gf.iter_batches(batch_size=32768,use_threads=False):
   flags.update(map(int,b.column(b.schema.get_field_index('key_issue_mask')).to_pylist()))
 assert sum(flags.values())<=n
 # Gate exercise reads only one committed derived batch,never source.
 fields=['parquet_physical_ordinal','published_at','available_at','assumed_available_at','availability_model_id','csv_logical_ordinal']
 kwargs=dict(filters=[('parquet_physical_ordinal','>=',oldrows)],max_batch_rows=2048,max_batch_bytes=1024**2,max_total_rows=n,max_total_bytes=n*256)
 gate='complete_facts permitted' if state['status']=='COMPLETE' else 'complete_facts rejected'
 if state['status']=='COMPLETE':
  it=iter_facts(root,t,fields,**kwargs);batch=next(it);it.close();assert batch.schema.metadata[b'global_table_complete']==b'True'
 else:
  try:next(iter_facts(root,t,fields,**kwargs))
  except RuntimeError as exc:assert 'PARTIAL' in str(exc)
  else:raise AssertionError('partialgate failed')
  it=iter_facts(root,t,fields,purpose='committed_partial_data_qa',**kwargs);batch=next(it);it.close();assert batch.schema.metadata[b'global_table_complete']==b'False'
 assert all(batch[v].null_count==len(batch) for v in fields[1:])
 assert bound(root/'state.json')==before_state
 for b in initial[t]:assert bound(Path(b['path']))==b
 parse=Counter();domains=0
 for name,c in qc_total.items():
  for code,label in CODES.items():parse[label]+=c[label]
  domains+=c['domain_violation_rows']
 results[t]={'status':'PASS_COMMITTED_PREFIX_POSTCHECK','state':state['status'],'committed_rows':n,'full_source_rows':s['source_rows'],'remaining_rows':s['source_rows']-n,'source_rows_read_in_postcheck':0,'ordinal_min':0,'ordinal_max':n-1,'facts_quality_key_ordinal_prefix_complete':True,'old_parts_unchanged':True,'parts':partinfo,'aggregate_parse_field_cells':dict(parse),'domain_violation_field_cells':domains,'context_counts':dict(context),'error_sidecar_count':sum(error_actual.values())+baseline['error_sidecar_count'],'new_error_sidecar_count':sum(error_actual.values()),'old_part_body_decode_in_postcheck':False,'old_prefix_proof_reused_rows':oldrows,'new_rows_stream_checked':n-oldrows,'old_prefix_proof_reference':str(D.parent/'G3_production_batch1_v1'/(t+'_postcheck.json')),'error_sidecar_check':'newparts ordinal inpart + exact per-field/code counts vsquality;oldsidecar proof reused byhash;not independent source reparse','key_QC':kq,'key_flag_mask_counts':{str(k):v for k,v in flags.items()},'reader_gate':gate,'NULL_actual_assumed_time_verified_first_committed_batch':len(batch),'reader_allrows_materialized':False}
 write(D/(t+'_postcheck.json'),results[t]);print(json.dumps({'table':t,'state':state['status'],'committed_rows':n,'postcheck':'PASS','context':dict(context)}),flush=True)
# Rootcatalog/shared engine not touched;oldsourceRG0 not consumed.
before=read(D/'shared_bindings_before.json');after=[bound(Path(b['path'])) for b in before];assert before==after
write(D/'committed_file_bindings.json',postbindings)
write(D/'postcheck_result.json',{'status':'PASS_ALL_THREE_COMMITTED_PREFIXES','tables':results,'shared_bindings_stable':True,'source_reads':0,'no_fullsource_independent_oracle_claim':True})
