"""G5 exact committed projection, no factor computation or original source access."""
from pathlib import Path
import io,os,json,hashlib,time,resource,shutil,csv,gzip,sys,traceback
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
Q=Path(__file__).resolve().parent;A=Q.parent;CAP=469762048
sys.path.insert(0,str(A));from quality_policy import fixture_checks
class Ledger:
 def __init__(self):self.used=37022416;self.reads=[]
 def charge(self,path,offset,n,role):
  if self.used+n>CAP:raise RuntimeError('CUMULATIVE_READ_CAP')
  self.used+=n;self.reads.append(dict(path=str(path),offset=offset,bytes=n,role=role))
 def small(self,path,role):
  p=Path(path);n=p.stat().st_size
  if self.used+n>CAP:raise RuntimeError('READ_CAP_BEFORE_OPEN')
  b=p.read_bytes();self.charge(p,0,len(b),role);return b
class Counted(io.RawIOBase):
 def __init__(self,path,b):self.path=Path(path);self.f=open(path,'rb',buffering=0);self.b=b
 def readable(self):return True
 def seekable(self):return True
 def tell(self):return self.f.tell()
 def seek(self,o,w=0):return self.f.seek(o,w)
 def read(self,n=-1):
  start=self.tell();n=os.fstat(self.f.fileno()).st_size-start if n<0 else n
  if self.b.used+n>CAP:raise RuntimeError('READ_CAP_BEFORE_BODY')
  z=self.f.read(n);self.b.charge(self.path,start,len(z),'G5_COMMITTED_COLUMN_CHUNK');return z
 def readinto(self,b):
  z=self.read(len(b));b[:len(z)]=z;return len(z)
 def close(self):
  if hasattr(self,'f')and not self.f.closed:self.f.close()
  super().close()
def dump(p,x):
 tmp=Path(str(p)+'.tmp');tmp.write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n');tmp.replace(p)
def sha(b):return hashlib.sha256(b).hexdigest()
def main():
 assert not(Q/'STARTED.json').exists(),'NO_BLIND_REPLAY; use committed checkpoint after investigation'
 assert shutil.disk_usage(Q).free>=2*1024**3
 fixture_checks();pa.set_cpu_count(2);pa.set_io_thread_count(2)
 b=Ledger();plan=json.loads(b.small(A/'exact_fact_quality_plan.json','OWNED_CONTROL'));refs=json.loads(b.small(Q/'reference_and_IO_plan.json','OWNED_CONTROL'));plan['fields']=plan['readset'][0]['columns'][7:37];assert len(plan['fields'])==30
 started=time.monotonic();dump(Q/'STARTED.json',dict(PID=os.getpid(),clock=time.time(),plan_sha=sha((A/'exact_fact_quality_plan.json').read_bytes()),cap=CAP));print('START',os.getpid(),flush=True)
 out=Q/'prepared';out.mkdir();commits=[];readrgs=set();before=[];native_counts={};states={};fieldqc={f:dict(valid=0,source_null=0,held=0,zero=0,negative=0)for f in plan['fields']}
 try:
  grouped={}
  for e in plan['readset']:grouped.setdefault(e['part_id'],{})[e['kind']]=e
  for index,(part,pair)in enumerate(grouped.items()):
   kept={}
   for kind in ('facts','quality'):
    e=pair[kind];path=Path(e['path']);s=path.stat();r=e['committed_reference'];assert(s.st_size,s.st_mtime_ns)==(r['bytes'],r['mtime_ns']);before.append(dict(path=str(path),bytes=s.st_size,mtime_ns=s.st_mtime_ns,sha256_inherited=r['sha256']))
    meta=pq.ParquetFile(pa.BufferReader(b.small(e['footer_cache'],'OWNED_CACHED_FOOTER'))).metadata;pieces=[]
    with Counted(path,b)as raw:
     pf=pq.ParquetFile(pa.PythonFile(raw,mode='r'),metadata=meta,pre_buffer=False)
     for rg in e['row_groups']:
      key=(part,kind,rg);assert key not in readrgs;readrgs.add(key)
      t=pf.read_row_group(rg,columns=e['columns'],use_threads=False)
      want=e['selected_ordinals_by_RG'][str(rg)];t=t.filter(pc.is_in(t['parquet_physical_ordinal'],value_set=pa.array(want,type=pa.int64())))
      assert sorted(t['parquet_physical_ordinal'].to_pylist())==sorted(want)
      pieces.append(t);del t
    s2=path.stat();assert(s2.st_size,s2.st_mtime_ns)==(r['bytes'],r['mtime_ns'])
    kept[kind]=pa.concat_tables(pieces);del pieces
   f,q=kept['facts'],kept['quality'];assert f['parquet_physical_ordinal'].to_pylist()==q['parquet_physical_ordinal'].to_pylist()
   fr,qr=f.to_pylist(),q.to_pylist()
   from quality_policy import classify
   for row,qual in zip(fr,qr):
    target=plan['targets'][row['ticker']];native_ok=row['native_security_id']==target and row['native_key_state']=='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME';native_counts[str(target)]=native_counts.get(str(target),0)+1
    control_ok=all(qual[c]==0 and qual['domain__'+c]==0 for c in ('ticker','dimension','date','reportperiod','fiscalperiod'))
    for field in plan['fields']:
     state=classify(row[field],qual[field],qual['domain__'+field],control_ok=control_ok,native_ok=native_ok,context_bits=row['row_issue_mask']);states[state]=states.get(state,0)+1
     k='valid'if state=='VALID'else'source_null'if state=='SOURCE_NULL'else'held';fieldqc[field][k]+=1
     if row[field]is not None:
      fieldqc[field]['zero']+=int(row[field]==0);fieldqc[field]['negative']+=int(row[field]<0)
   files=[]
   for kind,t in kept.items():
    dest=out/(part+'_'+kind+'.parquet');pq.write_table(t,dest,compression='zstd');encoded=b.small(dest,'OWNED_PROJECTION_READBACK');readback=pq.read_table(pa.BufferReader(encoded));assert t.equals(readback,check_metadata=True);files.append(dict(kind=kind,path=str(dest),bytes=len(encoded),sha256=sha(encoded)))
   commits.append(dict(part_id=part,rows=len(f),ordinals=f['parquet_physical_ordinal'].to_pylist(),files=files,source_references=[pair[k]['committed_reference']for k in ('facts','quality')]))
   dump(Q/'checkpoint.json',dict(status='PARTIAL',parts=commits,cumulative_bytes=b.used,read_rg_count=len(readrgs)))
   if index%8==0 or index==len(grouped)-1:print('PART',index+1,'/',len(grouped),'kept',sum(c['rows']for c in commits),'bytes',b.used,flush=True)
   del kept,f,q,fr,qr
  assert sum(c['rows']for c in commits)==219
  # Same-buffer hash then parse exact accepted reference inputs. No CSV NA coercion.
  reference_outputs=[]
  for ref in refs['references']:
   p=Path(ref['path']);s=p.stat();assert s.st_size==ref['bytes'];raw=b.small(p,'ACCEPTED_REFERENCE');assert sha(raw)==ref['sha256'];assert(p.stat().st_size,p.stat().st_mtime_ns)==(s.st_size,s.st_mtime_ns)
   if p.suffix=='.json':data=json.loads(raw);dest=out/'KHC_assets_overlay.json';dump(dest,data);nr=1
   else:
    text=gzip.decompress(raw).decode('utf-8-sig')if p.suffix=='.gz'else raw.decode('utf-8-sig');reader=csv.DictReader(io.StringIO(text));headers=reader.fieldnames
    if p.name=='security_master_native.csv':rows=[r for r in reader if r.get('ticker')in plan['targets']];dest=out/'security_master_selected.csv'
    elif p.name=='financial_nonreliance_notices.csv':rows=[r for r in reader if r.get('permaticker')in {str(v)for v in plan['targets'].values()}];dest=out/'nonreliance_selected.csv'
    else:rows=list(reader);dest=out/'sessions.csv'
    with dest.open('w',newline='')as h:w=csv.DictWriter(h,fieldnames=headers);w.writeheader();w.writerows(rows)
    nr=len(rows)
   reference_outputs.append(dict(source=ref,output=str(dest),rows=nr,bytes=dest.stat().st_size,sha256=sha(b.small(dest,'OWNED_REFERENCE_READBACK'))))
   print('REFERENCE',p.name,'selected',nr,'bytes',b.used,flush=True)
  dump(Q/'read_ledger.json',dict(prior_keys=36346067,cumulative=b.used,cap=CAP,operations=b.reads))
  dump(Q/'prepared_manifest.json',dict(status='COMPLETE_SHARED_INPUT_PROJECTION_NOT_FACTOR_RESULT',source_state_sha='e6ec63bf4b8517ed60e173185e8d192cb8c9fa9dd3e4de233960be9041502b2d',parts=commits,references=reference_outputs,fields=plan['fields'],targets=plan['targets'],source_rows=219,source_RG_count=len(readrgs),sidecar_source_RG_count=len(readrgs)//2,actual_published_at=None,actual_available_at=None,assumed_availability_policy='D5 first XNAS session strictly after filing date, at close; not publication proof',native_scope='direct snapshot reported class; no issuer allocation/FX',factor_runs=0))
  rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
  result=dict(status='COMPLETE_INPUT_PROJECTION_WAIT_INDEPENDENT_ACCEPTANCE',PID=os.getpid(),seconds=time.monotonic()-started,RSS_bytes=rss,cap=CAP,cumulative_charged_bytes=b.used,new_source_column_bytes=sum(r['bytes']for r in b.reads if r['role']=='G5_COMMITTED_COLUMN_CHUNK'),owned_footer_bytes=sum(r['bytes']for r in b.reads if r['role']=='OWNED_CACHED_FOOTER'),reference_bytes=sum(r['bytes']for r in b.reads if r['role']=='ACCEPTED_REFERENCE'),selected_rows=219,part_count=len(commits),native_counts=native_counts,cell_states=states,fieldQC=fieldqc,outputs_bytes=sum(p.stat().st_size for p in Q.rglob('*')if p.is_file()),source_before_after=before,source_facts_quality_RG_max_reads=1,raw_string_reads=0,factor_runs=0)
  assert rss<1024**3;assert result['outputs_bytes']<64*1024**2;dump(Q/'run_result.json',result);print('COMPLETE',json.dumps({k:v for k,v in result.items()if k not in ('source_before_after','fieldQC')},default=str),flush=True)
 except BaseException as ex:
  dump(Q/'failure.json',dict(error=repr(ex),traceback=traceback.format_exc(),PID=os.getpid(),cumulative_bytes=b.used,committed_parts=len(commits),source_read_ops=b.reads));print('FAILED',repr(ex),flush=True);raise
if __name__=='__main__':main()
