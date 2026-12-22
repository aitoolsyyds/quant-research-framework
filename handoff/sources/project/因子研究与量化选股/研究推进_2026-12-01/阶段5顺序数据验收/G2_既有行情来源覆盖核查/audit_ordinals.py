"""Read only source_row_id from frozen derived files; never read raw stock values."""
import argparse, hashlib, json, os, platform, resource, sys, time
from datetime import datetime, timezone
from pathlib import Path
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

ROOT=Path(__file__).resolve().parents[4]
BASE=ROOT/'因子研究与量化选股/研究推进_2026-12-01'
STORE=BASE/'B_数据适配/full_daily_v1/store'
OVER=BASE/'阶段5顺序数据验收/B_行情资格规模/missing_prices_increment_v1'
ACCEPT=ROOT/'因子研究与量化选股/中控/新中控接手_2026-12-01/B5_缺价映射增量中控验收_v1.json'
BUDGET=256*1024**2
BATCH=32768

def sha(p): return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def write(p,obj): p.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')
def rss(): return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
def stat(p):
    s=p.stat();return {'bytes':s.st_size,'mtime_ns':s.st_mtime_ns}
def member(bits,u): return (bits[u>>3] & (1 << (u&7)))!=0

def add(bits,local,before,arr,n):
    if arr.null_count: raise ValueError('null source_row_id')
    if not pa.types.is_integer(arr.type): raise ValueError('noninteger source_row_id schema')
    x=arr.to_numpy(zero_copy_only=False)
    if len(x) and (x.min()<0 or x.max()>=n): raise ValueError('out of range source_row_id')
    u,c=np.unique(x.astype(np.int64,copy=False),return_counts=True)
    old=member(bits,u); loc=member(local,u); cross=member(before,u)
    result={'rows':len(x),'new_unique':int((~old).sum()),'global_duplicate_occurrences':int((c-(~old)).sum()),'within_part_duplicate_occurrences':int((c-1).sum()+loc.sum()),'cross_part_overlap_occurrences':int(c[cross].sum())}
    masks=(1 << (u&7)).astype(np.uint8)
    np.bitwise_or.at(bits,u>>3,masks);np.bitwise_or.at(local,u>>3,masks)
    return result

def fixtures():
    n=17;b=np.zeros(3,dtype=np.uint8);l=b.copy();p=b.copy()
    a=add(b,l,p,pa.array([0,1,1,7,8,16],type=pa.int64()),n)
    z=add(b,l,p,pa.array([1,2],type=pa.int64()),n)
    assert a['new_unique']==5 and a['within_part_duplicate_occurrences']==1
    assert z['within_part_duplicate_occurrences']==1 and member(b,np.array([0,1,2,7,8,16])).all()
    p=b.copy();l.fill(0);c=add(b,l,p,pa.array([1,1,3],type=pa.int64()),n)
    assert c['cross_part_overlap_occurrences']==2 and c['within_part_duplicate_occurrences']==1 and c['global_duplicate_occurrences']==2
    rejected=[]
    for vals,typ in [([None],pa.int64()),([-1],pa.int64()),([17],pa.int64()),([1.0],pa.float64()),([True],pa.bool_()),([2**64-1],pa.uint64())]:
        try: add(b,l,p,pa.array(vals,type=typ),n)
        except ValueError: rejected.append(str(typ)+repr(vals))
    assert len(rejected)==6
    return {'status':'PASS','same_byte_bits':True,'within_and_cross_part_duplicates':True,'boundaries_0_16':True,'rejected':rejected}

def run(out):
    out.mkdir(parents=True,exist_ok=True)
    if (out/'result.json').exists(): raise RuntimeError('existing result; use new explicit --output directory')
    start=time.perf_counter(); baseline=rss(); started=datetime.now(timezone.utc).isoformat()
    write(out/'fixtures.json',fixtures())
    manifest=STORE/'manifest.json';m=json.loads(manifest.read_text());source=Path(m['source']['path'])
    with pq.ParquetFile(source) as f: n=f.metadata.num_rows; source_groups=f.num_row_groups
    assert n==m['source']['footer_rows']==m['counts']['rows']
    assert stat(source)=={k:m['source'][k] for k in ['bytes','mtime_ns']}
    paths=[STORE/f'bucket_{i:02d}.parquet' for i in range(64)]+[STORE/'quarantine.parquet']
    assert set(STORE.glob('bucket_*.parquet'))==set(paths[:-1]) and m['bucket_count']==64
    bindings={'namespace':'zero-based physical row ordinal in clean/stocks.parquet; NOT raw ZIP/CSV row number','source':{'path':str(source),**stat(source),'footer_rows':n,'row_groups':source_groups,'body_read':False},'store_manifest':{'path':str(manifest),'sha256':sha(manifest)},'producer':{'path':str(STORE.parent/'build_daily.py'),'sha256':sha(STORE.parent/'build_daily.py'),'evidence_lines':[14,55,62,91,131]},'inherited_source_receipt':m['source'],'overlay_manifest':{'path':str(OVER/'run_manifest.json'),'sha256':sha(OVER/'run_manifest.json')},'prior_value_acceptance':{'path':str(ACCEPT),'sha256':sha(ACCEPT),'decision':json.loads(ACCEPT.read_text())['decision']}}
    write(out/'scope_and_bindings.json',bindings)
    bits=np.zeros((n+7)//8,dtype=np.uint8);local=bits.copy();before=bits.copy();parts=[];qids=None
    for p in paths:
        initial=stat(p);np.copyto(before,bits);local.fill(0)
        result={'path':str(p),**initial,'rows':0,'new_unique':0,'global_duplicate_occurrences':0,'within_part_duplicate_occurrences':0,'cross_part_overlap_occurrences':0,'batches':0,'nulls':0,'min':None,'max':None}
        small=[]
        with pq.ParquetFile(p,memory_map=False,pre_buffer=False) as f:
            field=f.schema_arrow.field('source_row_id');assert pa.types.is_integer(field.type)
            ci=f.schema.names.index('source_row_id');result.update(arrow_type=str(field.type),footer_rows=f.metadata.num_rows,projected_compressed_bytes=sum(f.metadata.row_group(i).column(ci).total_compressed_size for i in range(f.num_row_groups)))
            for batch in f.iter_batches(batch_size=BATCH,columns=['source_row_id'],use_threads=False):
                arr=batch.column(0);v=add(bits,local,before,arr,n)
                for k,val in v.items():result[k]+=val
                result['batches']+=1
                if len(arr):
                    x=arr.to_numpy();lo=int(x.min());hi=int(x.max());result['min']=lo if result['min'] is None else min(lo,result['min']);result['max']=hi if result['max'] is None else max(hi,result['max'])
                    if p.name=='quarantine.parquet':small.extend(map(int,x))
                if rss()>BUDGET:raise MemoryError('256 MiB process peak exceeded')
        assert stat(p)==initial and result['rows']==result['footer_rows']
        parts.append(result)
        if p.name=='quarantine.parquet': qids=set(small);assert len(qids)==len(small)
        write(out/'progress.json',{'status':'RUNNING','pid':os.getpid(),'completed_parts':len(parts),'rows':sum(x['rows'] for x in parts),'elapsed_seconds':time.perf_counter()-start,'peak_rss_bytes':rss()})
        print(json.dumps({'part':p.name,'rows':result['rows'],'completed_parts':len(parts),'elapsed_seconds':round(time.perf_counter()-start,2)}),flush=True)
    lut=np.array([i.bit_count() for i in range(256)],dtype=np.uint8)
    covered=sum(int(lut[bits[i:i+65536]].sum()) for i in range(0,len(bits),65536))
    if n%8:covered-=int((int(bits[-1]) >> (n%8)).bit_count())
    bits.tofile(out/'coverage_bitmap.bin')
    relations={};sets={}
    for label,name in [('overlay','ordinary_price_overlay.parquet'),('preunit','unresolved_preseparation.parquet')]:
        p=OVER/name;initial=stat(p)
        with pq.ParquetFile(p,memory_map=False,pre_buffer=False) as f:
            assert pa.types.is_integer(f.schema_arrow.field('source_row_id').type)
            vals=[]
            for batch in f.iter_batches(columns=['source_row_id'],batch_size=BATCH,use_threads=False):
                a=batch.column(0);assert a.null_count==0;vals.extend(a.to_pylist())
        assert stat(p)==initial
        s=set(vals);assert all(type(x) is int and 0<=x<n for x in vals)
        sets[label]=s
        relations[label]={'path':str(p),**initial,'rows':len(vals),'unique':len(s),'duplicate_occurrences':len(vals)-len(s),'not_in_quarantine':len(s-qids),'in_original_mapped_partitions':int(member(before,np.array(sorted(s),dtype=np.int64)).sum()),'source_row_ids':sorted(s)}
    o=sets['overlay'];pre=sets['preunit']
    relations.update(quarantine_rows=len(qids),overlay_preunit_intersection=len(o&pre),quarantine_minus_overlay=len(qids-o),exact_quarantine_partition=(o|pre)==qids and not(o&pre),new_source_facts=0,semantics_basis='prior controller acceptance: 1234 ordinary identity/use supplement; 55 pre-separation facts retained; no value columns read')
    write(out/'overlay_relations.json',relations)
    totals={k:sum(p[k] for p in parts) for k in ['rows','new_unique','global_duplicate_occurrences','within_part_duplicate_occurrences','cross_part_overlap_occurrences','batches','projected_compressed_bytes']}
    passed=totals['rows']==covered==n and totals['global_duplicate_occurrences']==0 and relations['exact_quarantine_partition'] and relations['overlay']['rows']==1234 and relations['preunit']['rows']==55 and all(relations[x]['duplicate_occurrences']==relations[x]['not_in_quarantine']==relations[x]['in_original_mapped_partitions']==0 for x in ['overlay','preunit'])
    write(out/'part_counts.json',parts)
    result={'status':'PASS_SOURCE_ORDINAL_COVERAGE_ONLY' if passed else 'ISSUES','started_at_utc':started,'ended_at_utc':datetime.now(timezone.utc).isoformat(),'pid':os.getpid(),'source_rows':n,'covered_unique':covered,'missing_ordinals':n-covered,**totals,'mapped_rows':sum(x['rows'] for x in parts[:-1]),'quarantine_rows':parts[-1]['rows'],'projection_columns':['source_row_id'],'raw_source_body_read':False,'peak_rss_bytes':rss(),'library_baseline_peak_rss_bytes':baseline,'process_budget_bytes':BUDGET,'budget_pass':rss()<=BUDGET,'persistent_bitmap_bytes':int(bits.nbytes+local.nbytes+before.nbytes),'batch_rows':BATCH,'elapsed_seconds':time.perf_counter()-start,'environment':{'python':sys.version,'numpy':np.__version__,'pyarrow':pa.__version__,'platform':platform.platform(),'cpu_count':os.cpu_count()},'not_proved':['source numeric values or identity correctness beyond inherited acceptance','raw CSV physical ordinal correspondence','A public-kernel G2 registration','research effectiveness'],'resource_claim':'one actual audit run; elapsed is wall clock; RSS is process high-water including imported libraries; compressed column sizes are footer estimates, not measured disk I/O'}
    write(out/'result.json',result);write(out/'progress.json',{'status':'COMPLETE' if passed else 'ISSUES','pid':os.getpid(),'completed_parts':len(parts),'rows':totals['rows']})
    return result

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,default=Path(__file__).resolve().parent/'evidence_v1');args=parser.parse_args()
    try: print(json.dumps(run(args.output),ensure_ascii=False),flush=True)
    except Exception as exc:
        args.output.mkdir(parents=True,exist_ok=True);write(args.output/'failure.json',{'type':type(exc).__name__,'message':str(exc),'pid':os.getpid(),'peak_rss_bytes':rss()});raise
