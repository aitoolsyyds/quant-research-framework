"""Independentwrite/readback layout trialfromsamecachednormalizedfacts,nofactor/source reads."""
import json,time,os,threading,statistics,math,hashlib
from pathlib import Path
import numpy as np,pandas as pd,pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq,pyarrow.ipc as ipc,psutil
from prepare import OUT,put
m=json.loads((OUT/'input_cache_manifest.json').read_text());gold={r['name']:r for r in json.loads((OUT/'golden_manifest.json').read_text())['datasets']}

def metadata(name):
 return {'source_snapshot_id':'sharadar-full-history-2026-12-01-fixed-snapshot','source_table':name,'source_path':next((r['source']for r in m['source_receipts']if Path(r['source']).stem==name),'ARTIFICIAL_FIXTURE'),'source_file_id':name+':PINNED_CACHE_AND_SOURCE_RECEIPT','cleaning_version':'BENCHMARK_ONLY_NOT_PRODUCTION','unit_version':'frozen-unit-contract-test','published_at':None,'available_at':None,'assumed_available_at':None}
def withmeta(t,meta):
 for key,value in meta.items():t=t.append_column(key,pa.array([value]*len(t),type=pa.timestamp('ns','UTC')if key.endswith('_at')else pa.string()))
 return t

def defaults(raw,kind):
 test=pc.utf8_trim_whitespace(raw)if kind=='number'else raw
 return pc.cast(pc.if_else(pc.is_null(raw),1,pc.if_else(pc.equal(pc.fill_null(test,''),''),2,0)),pa.uint8())

def one(mode,rep):
 run=OUT/'layout_runs'/f'{mode}_r{rep}';run.mkdir(parents=True,exist_ok=False);start=time.perf_counter();process=psutil.Process();peak=[process.memory_info().rss];stop=threading.Event()
 def sample():
  while not stop.wait(.005):peak[0]=max(peak[0],process.memory_info().rss)
 thread=threading.Thread(target=sample,daemon=True);thread.start();receipts=[]
 try:
  for ds in m['datasets']:
   name=ds['name'];table=ipc.open_file(gold[name]['oracle_path']).read_all();expected=withmeta(table,metadata(name));specs=m['schemas'][name];primary=expected;side=None;meta=metadata(name)
   if mode=='virtual_sparse':
    ids=[];fields=[];codes=[]
    for i,s in enumerate(specs):
     q=table['q_'+s['name']];default=defaults(table[s['name']],s['kind']);where=np.flatnonzero(pc.not_equal(q,default).to_numpy(zero_copy_only=False))
     if len(where):ids.extend(pc.take(table['source_ordinal'],pa.array(where)).to_pylist());fields.extend([i]*len(where));codes.extend(pc.take(q,pa.array(where)).to_pylist())
    primary=table.drop(['q_'+s['name']for s in specs]);side=pa.table({'source_ordinal':pa.array(ids,type=pa.int64()),'field_index':pa.array(fields,type=pa.int16()),'issue':pa.array(codes,type=pa.uint8())})
   pq.write_table(primary,run/(name+'.parquet'),compression='zstd',compression_level=3,row_group_size=65536)
   if side is not None:
    pq.write_table(side,run/(name+'.issues.parquet'),compression='zstd',compression_level=3);(run/(name+'.manifest.json')).write_text(json.dumps(meta,ensure_ascii=False))
   restored=pq.read_table(run/(name+'.parquet'))
   if side is not None:
    exceptions=pq.read_table(run/(name+'.issues.parquet'));meta=json.loads((run/(name+'.manifest.json')).read_text());values={c:restored[c]for c in restored.column_names}
    for i,s in enumerate(specs):
     q=defaults(restored[s['name']],s['kind']);local=exceptions.filter(pc.equal(exceptions['field_index'],i))
     if len(local):
      idx=pc.index_in(restored['source_ordinal'],value_set=local['source_ordinal']);q=pc.if_else(pc.is_valid(idx),pc.take(local['issue'],idx),q)
     values['q_'+s['name']]=q
    restored=pa.table({c:values[c]for c in table.column_names});restored=withmeta(restored,meta)
   assert restored.equals(expected),name
   files=list(run.glob(name+'.*'));receipts.append({'name':name,'rows':len(restored),'bytes':sum(p.stat().st_size for p in files),'files':len(files),'sparse_exception_cells':None if side is None else len(side),'allvalues_raw_q_metadata_match':'PASS'})
 finally:stop.set();thread.join()
 result={'mode':mode,'rep':rep,'status':'PASS','wall_seconds':time.perf_counter()-start,'bytes':sum(r['bytes']for r in receipts),'rows':sum(r['rows']for r in receipts),'sampled_peak_rss_bytes':peak[0],'datasets':receipts,'load':os.getloadavg(),'measurement_scope':'cachedgoldenload+pack+write+fullreadbackreconstructcompare;notconversionenginebenchmark'};(run/'receipt.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));return result

def main():
 if(OUT/'layout_results.json').exists():raise RuntimeError('layoutformalalreadycomplete')
 results=[]
 for rep in range(1,6):
  for mode in (['dense_row_metadata','virtual_sparse']if rep%2 else['virtual_sparse','dense_row_metadata']):results.append(one(mode,rep))
 tables=json.loads((OUT.parent/'table_coverage_14.json').read_text());by={r['table']:r for r in tables};est=[]
 for group,names in [('G4',['daily','funds']),('G6',['holdings','holdings_ticker','holdings_investor'])]:
  est.append({'group':group,'tables':names,'current_RGx64_upper_bound':sum(by[n]['row_groups']*64 for n in names),'8RG_transactions_x64_upper_bound':sum(math.ceil(by[n]['row_groups']/8)*64 for n in names),'32RG_transactions_x64_upper_bound':sum(math.ceil(by[n]['row_groups']/32)*64 for n in names),'actual_full_table_bucket_occupancy':'NOT_SCANNED_NOT_PROVEN'})
 actual=[]
 for name,col in [('holdings','investorid'),('fundamentals','ticker')]:
  t=ipc.open_file(str(OUT/'cache'/(name+'.arrow'))).read_all();keys=pc.unique(t[col]).to_pylist();buckets={int.from_bytes(hashlib.sha256(str(v).encode()).digest()[:8],'big')%64 for v in keys};actual.append({'cached_dataset':name,'sample_unique_productkeys':len(keys),'observed_hash64_buckets':len(buckets),'notnativeIDkey_claim':True})
 put('layout_results.json',{'status':'PASS_10_INTERLEAVED_LAYOUT_ROUNDTRIPS','runs':results,'samecanonicaloutput':True,'conversion_not_timed_here':True,'metadata_null_actual_timestamps_not_filled':True})
 put('fragmentation_estimate.json',{'status':'METADATA_UPPER_BOUNDS_AND_BOUNDED_CACHE_OBSERVATION','groups':est,'cached_occupancy':actual,'source_RG_added':0,'recommendation':'separatecheckpointlogicalRGfromqueryservingfile;bounded8/32RGsuperchunkorbyte-targetrotationwithmemoryguard;atomicclose/receiptpersegment;failedsegmentrereadboundednotfullsource;do notbuffer32widefinancialRGsinRAM','cautions':'multiRGtransactionmayredo8/32uncommittedRGaftercrash;columnwide financialbufferssmallerthanholdings;filecount isupperboundnotactualallmarket count;needfuturememory/fileIOpilot,notproductionrewrite'})
 print({'layout_runs':len(results),'G4G6_RG64_upper_bound':sum(x['current_RGx64_upper_bound']for x in est)})
if __name__=='__main__':main()
