"""Exactly signed NI6 diagnostic fields and108ordinals; no NIQ calculations."""
import hashlib,io,json,os,resource,sys
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
P=Path(__file__).resolve().parent;BASE=P.parent;PLAN=BASE/'proposed_NI6_extension_plan.json';AUTH=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/NI六候选字段108记录一次诊断投影中控授权_v1.json');sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def peak():
 v=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
 return v if sys.platform=='darwin'else v*1024
class Counted(io.RawIOBase):
 def __init__(self,path,counter,maximum):self.f=open(path,'rb',buffering=0);self.counter=counter;self.maximum=maximum
 def readable(self):return True
 def seekable(self):return True
 def tell(self):return self.f.tell()
 def seek(self,n,w=0):return self.f.seek(n,w)
 def read(self,n=-1):
  if n<0 or self.counter['bytes_read']+n>self.maximum:raise MemoryError('NI6 byte budget pregate')
  b=self.f.read(n);self.counter['bytes_read']+=len(b);return b
 def readinto(self,b):v=self.read(len(b));b[:len(v)]=v;return len(v)
 def close(self):
  if not self.closed:self.f.close()
  super().close()
def main():
 if(P/'execution.json').exists():raise FileExistsError('single attempt only; no blind replay')
 a=json.loads(AUTH.read_text());plan=json.loads(PLAN.read_text());assert a['status']=='CONTROLLER_AUTHORIZED_SINGLE_NI6_108_ROW_DIAGNOSTIC_PROJECTION_NOT_IBQ_MAPPING';assert Path(a['plan']['path']).resolve()==PLAN.resolve()and a['plan']['sha256']==sha(PLAN);assert a['fields']==plan['new_numeric_fields']and a['limits']==plan['proposed_limits'];assert sha(a['approved_source_refs']['path'])==a['approved_source_refs']['sha256']
 refs=json.loads(Path(a['approved_source_refs']['path']).read_text());assert len(refs)==108 and len({r['parquet_physical_ordinal']for r in refs})==108
 known={r['parquet_physical_ordinal']:r for r in refs};assert {o for g in plan['groups']for o in g['ordinals']}==set(known)
 for g in plan['groups']:
  for b in[g['binding'],g['quality_binding']]:
   st=Path(b['path']).stat();assert(st.st_size,st.st_mtime_ns)==(b['bytes'],b['mtime_ns'])
  for o in g['ordinals']:assert known[o]['typed_fact_path']==g['binding']['path']and known[o]['typed_fact_sha256_fromacceptedstate']==g['binding']['sha256_fromacceptedstate']
 budget=a['limits'];pa.set_cpu_count(budget['Arrow_threads']);pa.set_io_thread_count(budget['Arrow_threads']);counts={kind:{'bytes_read':0,'physical_rows':0,'RGs':0,'files':0,'selected_rows':0}for kind in['fact','quality']};rss=peak();factchunks=[];qualitychunks=[];checkpoints=[]
 write('execution.json',{'status':'RUNNING','PID':os.getpid(),'command':[sys.executable,'-B',str(Path(__file__).resolve())],'authorization':{'path':str(AUTH),'sha256':sha(AUTH)},'plan_sha256':sha(PLAN)})
 try:
  for g in plan['groups']:
   for kind,bkey,rgkey,columns in[('fact','binding','fact_RGs',plan['fact_columns']),('quality','quality_binding','quality_RGs',plan['quality_columns'])]:
    b=g[bkey];before=Path(b['path']).stat();assert(before.st_size,before.st_mtime_ns)==(b['bytes'],b['mtime_ns'])
    with Counted(b['path'],counts[kind],budget[kind+'_file_read_bytes'])as stream:
     with pq.ParquetFile(pa.PythonFile(stream,mode='r'))as f:
      assert set(columns)<=set(f.schema_arrow.names)
      for item in g[rgkey]:
       rg=item['RG'];assert f.metadata.row_group(rg).num_rows==item['physical_rows'];table=f.read_row_group(rg,columns=columns,use_threads=False);counts[kind]['physical_rows']+=len(table);counts[kind]['RGs']+=1
       selected=table.filter(pc.is_in(table['parquet_physical_ordinal'],value_set=pa.array(g['ordinals'],type=pa.int64())));counts[kind]['selected_rows']+=len(selected)
       (factchunks if kind=='fact'else qualitychunks).append(selected);del table,selected
    after=Path(b['path']).stat();assert(after.st_size,after.st_mtime_ns)==(before.st_size,before.st_mtime_ns);counts[kind]['files']+=1;rss=max(rss,peak());assert counts[kind]['physical_rows']<=budget[kind+'_physical_rows']and counts[kind]['selected_rows']<=108 and rss<=budget['RSS_bytes']
   checkpoints.append({'fact_binding':g['binding'],'quality_binding':g['quality_binding'],'stat_unchanged':True,'counts':{k:dict(v)for k,v in counts.items()},'peak_RSS_bytes':rss});write('checkpoints.json',checkpoints);print(json.dumps({'status':'NI6_PART_COMPLETE','PID':os.getpid(),'counts':counts,'peak_RSS_bytes':rss}),flush=True)
  fact=pa.concat_tables(factchunks).sort_by('parquet_physical_ordinal');quality=pa.concat_tables(qualitychunks).sort_by('parquet_physical_ordinal');fr=fact.to_pylist();qr=quality.to_pylist();assert len(fr)==len(qr)==108 and len({r['parquet_physical_ordinal']for r in fr})==108
  for kind in['fact','quality']:assert counts[kind]['physical_rows']==696219 and counts[kind]['RGs']==97 and counts[kind]['files']==84 and counts[kind]['selected_rows']==108
  assert fact['parquet_physical_ordinal'].to_pylist()==quality['parquet_physical_ordinal'].to_pylist()==sorted(known)
  pairs=[]
  for row,q in zip(fr,qr):
   ref=known[row['parquet_physical_ordinal']]
   for col in['ticker','dimension','date','reportperiod','fiscalperiod']:assert str(row[col])==str(ref[col]),(col,row[col],ref[col])
   for field in plan['new_numeric_fields']:
    assert str(fact.schema.field(field).type).startswith('decimal256');code=q[field];domain=q['domain__'+field];assert 0<=code<=12 and 0<=domain<=15;nonnull=row[field]is not None
    if code==0:assert nonnull
    if code in(1,2,3):assert not nonnull
    pairs.append({'ordinal':row['parquet_physical_ordinal'],'field':field,'enum':code,'domain_bits':domain,'nonnull':nonnull})
  pq.write_table(fact,P/'ni6_selected.parquet');pq.write_table(quality,P/'ni6_quality.parquet');write('field_pairs.json',pairs);write('source_context.json',refs)
  write('read_receipt.json',{'status':'COMPLETE_DIAGNOSTIC_NI6_NOT_IBQ_MAPPING','PID':os.getpid(),'authorization':{'path':str(AUTH),'sha256':sha(AUTH)},'plan_sha256':sha(PLAN),'counts':counts,'peak_RSS_bytes':rss,'Arrow_threads':2,'selected_rows':108,'fact_columns':fact.num_columns,'quality_columns':quality.num_columns,'numeric_types':{n:str(fact.schema.field(n).type)for n in plan['new_numeric_fields']},'output_sha256':sha(P/'ni6_selected.parquet'),'quality_sha256':sha(P/'ni6_quality.parquet'),'NIQ_formula_runs':0,'new_securities':0,'rawZIP_reads':0,'source_passes_each_kind':1})
  write('execution.json',{'status':'COMPLETE','PID':os.getpid(),'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),'command':[sys.executable,'-B',str(Path(__file__).resolve())],'authorization_sha256':sha(AUTH),'no_factor_computation':True});print(json.dumps({'status':'COMPLETE_DIAGNOSTIC_NI6','counts':counts,'peak_RSS_bytes':rss}),flush=True)
 except Exception as exc:
  write('failure.json',{'status':'FAILED_RETAINED_NO_REPLAY','PID':os.getpid(),'exception_type':type(exc).__name__,'message':str(exc),'counts':counts,'peak_RSS_bytes':peak()});raise
if __name__=='__main__':main()
