"""Execute conversion+actualParquetwrite+fullreadbackcomparison;cachedinputs only."""
import argparse,os,sys,time,json,threading,resource,traceback,cProfile,pstats,io
from pathlib import Path
parser=argparse.ArgumentParser();parser.add_argument('--engine',required=True);parser.add_argument('--mode',default='strict76');parser.add_argument('--run-id',required=True);parser.add_argument('--threads',type=int,default=2);parser.add_argument('--batch',type=int,default=65536);parser.add_argument('--profile',action='store_true');args=parser.parse_args()
os.environ['POLARS_MAX_THREADS']=str(args.threads);os.environ['PYTHONDONTWRITEBYTECODE']='1'
import numpy as np,pandas as pd,pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq,pyarrow.ipc as ipc,psutil
from prepare import OUT,put,sha
from converters import reference,vector,qc,D128,D256
pa.set_cpu_count(args.threads);pa.set_io_thread_count(1)
manifest=json.loads((OUT/'input_cache_manifest.json').read_text());goldens={r['name']:r for r in json.loads((OUT/'golden_manifest.json').read_text())['datasets']}
run=OUT/'runs'/args.run_id;run.mkdir(parents=True,exist_ok=False)

def pack(table,wide,specs,mode):
 if mode=='strict76':return table,None
 if mode!='layered128':raise ValueError(mode)
 primary=table;ids=[];cols=[];values=[]
 for index,spec in enumerate(specs):
  name=spec['name']
  if spec['kind']!='number':continue
  w=pa.array(wide[name]);arr=table['n_'+name];primary=primary.set_column(primary.schema.get_field_index('n_'+name),'n_'+name,pc.cast(pc.if_else(w,None,arr),D128))
  positions=np.flatnonzero(wide[name])
  if len(positions):ids.extend(pc.take(table['source_ordinal'],pa.array(positions)).to_pylist());cols.extend([index]*len(positions));values.extend(pc.take(arr,pa.array(positions)).to_pylist())
 side=pa.table({'source_ordinal':pa.array(ids,type=pa.int64()),'field_index':pa.array(cols,type=pa.int16()),'exact_value':pa.array(values,type=D256)})
 return primary,side

def restore(primary,side,specs):
 if side is None:return primary
 table=primary
 for index,spec in enumerate(specs):
  if spec['kind']!='number':continue
  name='n_'+spec['name'];arr=pc.cast(table[name],D256);local=side.filter(pc.equal(side['field_index'],index))
  if len(local):
   lookup=pc.index_in(table['source_ordinal'],value_set=local['source_ordinal']);extra=pc.take(local['exact_value'],lookup);arr=pc.if_else(pc.is_valid(lookup),extra,arr)
  table=table.set_column(table.schema.get_field_index(name),name,arr)
 return table

process=psutil.Process();baseRSS=process.memory_info().rss;peak=[baseRSS];stop=threading.Event()
def sample():
 while not stop.wait(.005):peak[0]=max(peak[0],process.memory_info().rss)
monitor=threading.Thread(target=sample,daemon=True);monitor.start();profiler=cProfile.Profile()if args.profile else None
record={'run_id':args.run_id,'engine':args.engine,'mode':args.mode,'threads':args.threads,'batch_rows':args.batch,'profiled_not_formal_timing':args.profile,'pid':os.getpid(),'started_at':pd.Timestamp.now(tz='Australia/Melbourne').isoformat(),'load_start':os.getloadavg(),'rss_baseline_bytes':baseRSS,'status':'RUNNING','datasets':[]};cpu0=time.process_time();t0=time.perf_counter()
if profiler:profiler.enable()
try:
 for ds in manifest['datasets']:
  name=ds['name'];specs=manifest['schemas'][name];s0=time.perf_counter();raw=ipc.open_file(ds['path']).read_all();loaded=time.perf_counter();chunks=[];wideparts={s['name']:[]for s in specs if s['kind']=='number'}
  for start in range(0,len(raw),args.batch):
   chunk=raw.slice(start,args.batch);normalized,w=reference(chunk,specs)if args.engine=='python_pandas'else vector(chunk,specs,args.engine,args.threads);chunks.append(normalized)
   for key in wideparts:wideparts[key].append(w[key])
  table=pa.concat_tables(chunks);wide={key:np.concatenate(value)for key,value in wideparts.items()};check=qc(table,args.engine,args.threads);primary,side=pack(table,wide,specs,args.mode);converted=time.perf_counter()
  file=run/(name+'.parquet');pq.write_table(primary,file,compression='zstd',compression_level=3,row_group_size=65536,use_dictionary=True)
  sidefile=None
  if side is not None:sidefile=run/(name+'.wide.parquet');pq.write_table(side,sidefile,compression='zstd',compression_level=3)
  written=time.perf_counter();saved=pq.read_table(file);savedside=None if sidefile is None else pq.read_table(sidefile);restored=restore(saved,savedside,specs);expected=ipc.open_file(goldens[name]['oracle_path']).read_all()
  assert restored.equals(expected),{'dataset':name,'mismatching':[c for c in expected.column_names if not expected[c].equals(restored[c])]}
  assert len(saved)==ds['rows']and saved.column_names==primary.column_names
  validated=time.perf_counter();bytes_written=file.stat().st_size+(0 if sidefile is None else sidefile.stat().st_size)
  record['datasets'].append({'name':name,'rows_read':len(raw),'rows_written':len(saved),'input_cache_bytes':ds['bytes'],'output_bytes':bytes_written,'sidecar_wide_cells':0 if side is None else len(side),'columns':len(saved.column_names),'load_seconds':loaded-s0,'convert_qc_pack_seconds':converted-loaded,'write_seconds':written-converted,'readback_oracle_compare_seconds':validated-written,'end_to_end_seconds':validated-s0,'roundtrip_all_values_flags_raw_keys':'PASS','source_ordinal_QC':check})
 record.update(status='PASS',wall_seconds=time.perf_counter()-t0,cpu_seconds=time.process_time()-cpu0,output_bytes=sum(r['output_bytes']for r in record['datasets']),rows=sum(r['rows_written']for r in record['datasets']),input_cache_bytes=sum(r['input_cache_bytes']for r in record['datasets']))
except BaseException:
 record.update(status='FAIL',wall_seconds=time.perf_counter()-t0,error=traceback.format_exc())
finally:
 if profiler:
  profiler.disable();profiler.dump_stats(run/'profile.pstats');stream=io.StringIO();pstats.Stats(profiler,stream=stream).strip_dirs().sort_stats('cumulative').print_stats(35);(run/'profile.txt').write_text(stream.getvalue())
 stop.set();monitor.join();record.update(rss_sampled_peak_bytes=max(peak[0],process.memory_info().rss),rss_sampled_increment_bytes=peak[0]-baseRSS,ru_maxrss_process_lifetime_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,load_end=os.getloadavg(),finished_at=pd.Timestamp.now(tz='Australia/Melbourne').isoformat());put(str((run/'receipt.json').relative_to(OUT)),record)
print(json.dumps({k:record.get(k)for k in ['run_id','status','wall_seconds','output_bytes','rows','rss_sampled_peak_bytes']},ensure_ascii=False),flush=True)
if record['status']!='PASS':sys.exit(1)
