from pathlib import Path
import sys,os,tempfile,subprocess,json,statistics,hashlib
from datetime import date,datetime,timezone
import pyarrow as pa,pyarrow.parquet as pq
P=Path(__file__).resolve().parent
for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS']:os.environ[k]='2'
schema=pa.schema([('permaticker',pa.int64()),('date',pa.date32()),('price_index_return',pa.float64()),('return_status',pa.uint8()),('field_issue_mask',pa.uint16()),('assumed_available_at',pa.timestamp('ns',tz='UTC')),('v16_file_ordinal',pa.uint64())]);results=[]
with tempfile.TemporaryDirectory(dir=P)as td:
 root=Path(td);seed=root/'seed.parquet'
 with pq.ParquetWriter(seed,schema,compression='zstd',write_statistics=False)as w:
  for i in range(277):w.write_table(pa.Table.from_pylist([dict(permaticker=1,date=date(2000,1,1),price_index_return=.1,return_status=0,field_issue_mask=0,assumed_available_at=datetime(2000,2,1,tzinfo=timezone.utc),v16_file_ordinal=i)],schema=schema))
 for i in range(384):os.link(seed,root/f'fixture_{i:04}.parquet')
 for trial in range(5):
  for mode in ['old','bounded']:
   out=P/f'{trial}_{mode}.json'
   with (P/f'{trial}_{mode}.log').open('wb')as log:r=subprocess.run([sys.executable,'-B',str(P/'benchmark_worker.py'),str(root),mode,'3',str(out)],stdout=log,stderr=subprocess.STDOUT,timeout=30)
   assert r.returncode==0,(trial,mode,r.returncode)
   z=json.loads(out.read_text());assert z['body_reads']==0 and z['metadata_only'] and z['files']==384 and not z['safety_stop_900MiB']
   assert z['peak_RSS']<1073741824
   if mode=='bounded':assert z['reader']['parsed_highwater']<=4 and z['reader']['parse_calls']==1152 and z['reader']['files_cached']==384
   else:assert z['reader']['parsed_objects_kept']==384
   z['trial']=trial;results.append(z)
summary={}
for mode in ['old','bounded']:
 rs=[r for r in results if r['mode']==mode];summary[mode]={k:{'median':statistics.median(r[k]for r in rs),'min':min(r[k]for r in rs),'max':max(r[k]for r in rs)}for k in ['peak_RSS','RSS_delta','wall_seconds','CPU_seconds']}
assert summary['bounded']['peak_RSS']['max']<summary['old']['peak_RSS']['min']
out={'status':'PASS_ROOT_BOUNDED_METADATA_HEAP_MECHANISM_5PAIRS','runs_per_side':5,'order':'old,bounded alternating','generated_files':384,'RGs_each':277,'passes_each':3,'summary':summary,'work_proven':'384distinctpaths withsame277RGmetadata; oldkeeps384parsedobjects; boundedmax4/1152actualparses; zeroColumnPages','limits':'RSS1GiB/perchild30s; fixtureisownartificialhardlinks; no source reads','measurement_limit':'Tracemallocenabledforboth; CPU/wallnotproductionbenchmark. PerprocessRSSscopeonly; notendtoendrecoveryproof orfullrealworkloadcompressionclaim','real_data_reads':0,'kernel_changes':False,'readers':{n:hashlib.sha256((P/n).read_bytes()).hexdigest()for n in ['footer_reader.py','benchmark_worker.py']}}
(P/'result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps(out,ensure_ascii=False))
