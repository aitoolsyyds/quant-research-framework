from pathlib import Path
from decimal import Decimal as D
from datetime import datetime,date
import json,hashlib,io,csv,os,sys,time,resource
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;N=H.parent;A=N/'A_REAL财报162共享输入_v45';V=A/'run_shared_v3';start=time.monotonic();checks={};fail=[];reads=[];pa.set_cpu_count(2);pa.set_io_thread_count(2)
def ck(ok,k,x=None):
 checks[k]=checks.get(k,0)+1
 if not ok:fail.append({'check':k,'detail':x})
def read(p):
 b=Path(p).read_bytes();reads.append({'path':str(p),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()});return b
m=json.loads(read(V/'prepared_manifest.json'));initial=json.loads((H/'result.json').read_text());required=(V/'input_contexts.json').stat().st_size+sum(f['bytes']for p in m['parts']for f in p['files']if f['kind']=='facts')+sum(r['bytes']for r in m['references']if Path(r['output']).name in['sessions.csv','KHC_assets_overlay.json'])+sum((N/d/'specs.json').stat().st_size for d in ['D_财报155上下文缺失与合并修复_v31','D_有符号角色七项共享上下文_v32'])+(A/'requests162_targets5.json').stat().st_size
prior=initial['detail']['prepared_bytes']+initial['detail']['metadata_and_footer_bytes'];assert prior+required<32*2**20,('BUDGET_BEFORE_READ',prior,required)
rows={}
for p in m['parts']:
 for f in p['files']:
  if f['kind']!='facts':continue
  b=read(f['path']);assert len(b)==f['bytes']and hashlib.sha256(b).hexdigest()==f['sha256'];t=pq.read_table(pa.BufferReader(b),use_threads=True)
  for a in t.to_pylist():rows[a['parquet_physical_ordinal']]=(a,p['part_id'])
contexts=json.loads(read(V/'input_contexts.json'));refs={Path(r['output']).name:r for r in m['references']};sessions=list(csv.DictReader(io.StringIO(read(refs['sessions.csv']['output']).decode())));ses=sorted((date.fromisoformat(r['session_date']),datetime.fromisoformat(r['close']))for r in sessions);overlay=json.loads(read(refs['KHC_assets_overlay.json']['output']));exceptions=[]
for c in contexts:
 for a in c['facts']+c['unclocked_candidates']:
  orig,part=rows[a['parquet_physical_ordinal']];f=a['field'];ck(orig['native_security_id']==int(c['security_id'].split(':')[1])and orig['dimension']==c['dimension'],'context_key',(a['parquet_physical_ordinal'],f));ck(a['source_row_group']==orig['source_row_group']and a['source_row_offset']==orig['source_row_offset']and a['prepared_locator']['part_id']==part,'context_locator',(a['parquet_physical_ordinal'],f))
  if a['status']=='valid_native_fact':
   if f=='assets'and orig['native_security_id']==165518 and any('assets_overlay'in x for x in a['qualifiers']):
    ck(D(a['value'])in[D(str(overlay['original_assets'])),D(str(overlay['corrected_assets']))],'explicit_KHC_overlay',a['parquet_physical_ordinal']);exceptions.append({'ordinal':a['parquet_physical_ordinal'],'field':f,'qualifiers':a['qualifiers']})
   else:ck(orig[f]is not None and D(a['value']).as_tuple()==orig[f].as_tuple(),'exact_normalized_Decimal_tuple',(a['parquet_physical_ordinal'],f))
  elif a['source_quality_state']=='SOURCE_NULL':ck(a['value']is None and orig[f]is None,'sourceNULL_preserved',(a['parquet_physical_ordinal'],f))
  if a['assumed_available_at']is not None:
   filing=date.fromisoformat(a['filing_date'][:10]);expected=next(t for d,t in ses if d>filing);ck(datetime.fromisoformat(a['assumed_available_at'])==expected,'strict_next_session_close_model',(a['parquet_physical_ordinal'],f))
  ck(a['published_at']is None and a['available_at']is None,'publication_not_invented',(a['parquet_physical_ordinal'],f))
d31=json.loads(read(N/'D_财报155上下文缺失与合并修复_v31/specs.json'))['records'];d32=json.loads(read(N/'D_有符号角色七项共享上下文_v32/specs.json'))['records'];requests=json.loads(read(A/'requests162_targets5.json'))['requests'];ck({x['source_id']for x in requests}==set(d31)|set(d32)and not(set(d31)&set(d32)),'exact155plus7_sources')
out={'status':'PASS_CONTEXT_VALUES_CLOCKS_AND_SOURCESET'if not fail else'ISSUES','PID':os.getpid(),'actual_exit':0 if not fail else 1,'seconds':time.monotonic()-start,'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'checks':checks,'findings':fail,'reads':reads,'initial_and_this_small_read_bytes':prior+sum(x['bytes']for x in reads),'small_cap':32*2**20,'source_G5_additional_reads':0,'formula_runs':0,'explicit_KHC_overlay_cells':exceptions};(H/'context_value_clock_audit.json').write_text(json.dumps(out,ensure_ascii=False,indent=2));print(json.dumps({k:out[k]for k in['status','PID','actual_exit','seconds','peak_RSS_bytes','checks','initial_and_this_small_read_bytes']},ensure_ascii=False));print('findings',len(fail));sys.exit(out['actual_exit'])
