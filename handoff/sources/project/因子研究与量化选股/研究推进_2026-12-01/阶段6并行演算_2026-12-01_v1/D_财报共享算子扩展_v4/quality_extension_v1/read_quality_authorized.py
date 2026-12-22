"""One explicitly authorized quality extension; no fact source I/O or formulas."""
import argparse,hashlib,io,json,os,resource,sys
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
P=Path(__file__).resolve().parent;PLAN=P.parent/'quality_extension_plan.json'
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def write(name,value):(P/name).write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n')
def peak():
 v=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
 return v if sys.platform=='darwin'else v*1024
class Counted(io.RawIOBase):
 def __init__(self,path,counts,maximum):self.f=open(path,'rb',buffering=0);self.counts=counts;self.maximum=maximum
 def readable(self):return True
 def seekable(self):return True
 def tell(self):return self.f.tell()
 def seek(self,offset,whence=0):return self.f.seek(offset,whence)
 def read(self,n=-1):
  if n<0 or self.counts['bytes_read']+n>self.maximum:raise MemoryError('quality read byte pregate')
  data=self.f.read(n);self.counts['bytes_read']+=len(data);return data
 def readinto(self,buf):data=self.read(len(buf));buf[:len(data)]=data;return len(data)
 def close(self):
  if not self.closed:self.f.close()
  super().close()
def run(authorization):
 auth=json.loads(authorization.read_text());plan=json.loads(PLAN.read_text())
 if auth.get('status')!='CONTROLLER_AUTHORIZED_SINGLE_SHARED_108X38_QUALITY_PROJECTION':raise ValueError('not controller authorization')
 if Path(auth['plan']['path']).resolve()!=PLAN.resolve()or auth['plan']['sha256']!=sha(PLAN):raise ValueError('authorization does not bind exact plan')
 budget=auth['budgets'];maxrows=budget.get('quality_physical_rows',budget.get('physical_quality_rows'));maximum=budget['file_read_bytes']
 assert maxrows<=plan['budgets']['physical_quality_rows'] and maximum<=plan['budgets']['file_read_bytes'] and budget['RSS_bytes']<=plan['budgets']['RSS_bytes'] and budget['Arrow_threads']<=2
 if(P/'execution.json').exists():raise FileExistsError('no automatic replay: retain prior attempt and seek controller direction')
 pa.set_cpu_count(budget['Arrow_threads']);pa.set_io_thread_count(budget['Arrow_threads'])
 write('execution.json',{'status':'RUNNING','PID':os.getpid(),'authorization':{'path':str(authorization.resolve()),'sha256':sha(authorization)},'command':[sys.executable,'-B',str(Path(__file__).resolve()),'--authorization',str(authorization.resolve())]})
 counts={'bytes_read':0,'physical_quality_rows':0,'files':0,'RGs':0,'selected_rows':0,'new_slots':0,'peak_RSS_bytes':peak()};mat={};bindings=[]
 for key in ['cache','source_refs','reused_quality']:assert sha(plan[key]['path'])==plan[key]['sha256']
 for row in pq.read_table(plan['reused_quality']['path']).to_pylist():mat[row['parquet_physical_ordinal']]={k:v for k,v in row.items()if k!='parquet_physical_ordinal'}
 reused_ordinals=set(mat)
 fields=plan['numeric_fields']+plan['control_fields'];checkpoints=[]
 for g in plan['groups']:
  b=g['binding'];path=Path(b['path']);before=path.stat();assert(before.st_size,before.st_mtime_ns)==(b['bytes'],b['mtime_ns']);targets={t['ordinal']:t for t in g['targets']}
  with Counted(path,counts,maximum)as raw:
   with pq.ParquetFile(pa.PythonFile(raw,mode='r'))as f:
    for selected in g['row_groups']:
     rg=selected['RG'];assert f.metadata.row_group(rg).num_rows==selected['physical_rows']
     batch=f.read_row_group(rg,columns=g['columns'],use_threads=False);counts['physical_quality_rows']+=len(batch);counts['RGs']+=1
     chosen=batch.filter(pc.is_in(batch['parquet_physical_ordinal'],value_set=pa.array(list(targets),type=pa.int64())))
     counts['selected_rows']+=len(chosen)
     for row in chosen.to_pylist():
      ordinal=row['parquet_physical_ordinal'];dest=mat.setdefault(ordinal,{})
      for field in targets[ordinal]['needed_fields']:
       assert field not in dest and 'domain__'+field not in dest,'duplicate new slot'
       dest[field]=row[field];dest['domain__'+field]=row['domain__'+field];counts['new_slots']+=1
     del batch,chosen
  after=path.stat();assert(after.st_size,after.st_mtime_ns)==(before.st_size,before.st_mtime_ns)
  counts['files']+=1;counts['peak_RSS_bytes']=max(counts['peak_RSS_bytes'],peak());assert counts['bytes_read']<=maximum and counts['physical_quality_rows']<=maxrows and counts['peak_RSS_bytes']<=budget['RSS_bytes'] and counts['selected_rows']<=108
  checkpoints.append({'path':str(path),'source_sha256_from_accepted_cache':b['sha256'],'stat_unchanged':True,'counts':dict(counts)});write('checkpoints.json',checkpoints)
  print(json.dumps({'status':'QUALITY_PART_COMPLETE','PID':os.getpid(),**counts}),flush=True)
 assert len(mat)==108 and counts['selected_rows']==108 and counts['new_slots']==plan['new_slots'] and counts['physical_quality_rows']==plan['physical_quality_rows']
 assert counts['files']==plan['part_count']and counts['RGs']==plan['RG_count']
 expected_columns={x for field in fields for x in [field,'domain__'+field]}
 for row in mat.values():assert set(row)==expected_columns
 refs=json.loads(Path(plan['source_refs']['path']).read_text());cache={r['parquet_physical_ordinal']:r for r in pq.read_table(plan['cache']['path']).to_pylist()};assert set(cache)==set(mat)
 pairs=[];out=[]
 for ordinal in sorted(mat):
  row=mat[ordinal];out.append({'parquet_physical_ordinal':ordinal,**row})
  for field in fields:
   code=row[field];domain=row['domain__'+field];assert 0<=code<=12 and 0<=domain<=15
   exists=cache[ordinal][field]is not None
   if code==0:assert exists,('VALID quality but missing cached value',ordinal,field)
   if code in(1,2,3):assert not exists,('source missing quality but cached value',ordinal,field)
   pairs.append({'ordinal':ordinal,'field':field,'enum':code,'domain_bits':domain,'nonnull':exists,'reused':ordinal in reused_ordinals and field in plan['reused_quality']['fields']})
 pq.write_table(pa.Table.from_pylist(out),P/'quality108.parquet')
 write('field_pairs.json',{'status':'EXACT_ENUM_DOMAIN_VALUE_PRESENCE_CHECKED_NOT_ALL_VALID_ASSUMED','pairs':pairs})
 write('read_receipt.json',{'status':'COMPLETE_108_ROWS_4104_SLOTS_WAIT_CONTROLLER','authorization':{'path':str(authorization.resolve()),'sha256':sha(authorization)},'plan_sha256':sha(PLAN),'counts':counts,'output_sha256':sha(P/'quality108.parquet'),'source_fact_reads':0,'rawZIP_reads':0,'assumed_clocks_not_actual_publication':True,'quality_status_does_not_authorize_formula_semantics':True})
 write('execution.json',{'status':'COMPLETE','PID':os.getpid(),'command':[sys.executable,'-B',str(Path(__file__).resolve()),'--authorization',str(authorization.resolve())],'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),'no_formula_computation':True})
 print(json.dumps({'status':'COMPLETE','PID':os.getpid(),**counts}),flush=True)
if __name__=='__main__':
 parser=argparse.ArgumentParser();parser.add_argument('--authorization',required=True,type=Path);args=parser.parse_args();run(args.authorization)
