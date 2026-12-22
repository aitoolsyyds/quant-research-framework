"""Repartition the tiny existing overlay into native-pure prepared frames; preserve every value."""
from pathlib import Path
import json,hashlib,sys,collections,resource
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent
A68=HERE.parents[1]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_MONTH61校准输入物化_v68'
sys.path.insert(0,str(A68));import projection_domain as domain
pa.set_cpu_count(2);pa.set_io_thread_count(2)
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def main():
 audit=json.loads((HERE/'CANDIDATE_INPUT_READBACK.json').read_bytes());ref=audit['payload'];assert pin(Path(ref['path']))==ref
 source=pq.ParquetFile(ref['path']);table=source.read(use_threads=False);assert table.schema.equals(domain.SCHEMA,check_metadata=True) and len(table)==778
 out=HERE/'prepared_overlay';out.mkdir(exist_ok=False);parts=[];collected=[]
 for native in [641563,641950]:
  rows=table.filter(pc.equal(table['native_security_id'],native));assert len(rows)==audit['natives'][str(native)]['rows'];target=out/f'native_{native}.parquet'
  pq.write_table(rows,target,row_group_size=len(rows),compression='zstd',version='2.6',use_dictionary=True)
  reader=pq.ParquetFile(target);back=reader.read(use_threads=False);assert reader.num_row_groups==1 and back.schema.equals(rows.schema,check_metadata=True)
  digest=domain.exact_hash(rows);assert digest==domain.exact_hash(back)
  assert all(ns==2 for ns in back['source_namespace_id'].to_pylist())
  parts.append(dict(native=native,facts=pin(target),rows=len(back),cache_row_group=0,hash=digest,day_start=min(back['date'].to_pylist()).isoformat(),day_end=max(back['date'].to_pylist()).isoformat(),source_carrier_rg=sorted(set(back['carrier_row_group'].to_pylist())),source_carrier_ordinals=[min(back['carrier_physical_ordinal'].to_pylist()),max(back['carrier_physical_ordinal'].to_pylist())]));collected.append(back)
 assert domain.exact_hash(pa.concat_tables(collected))==domain.exact_hash(table),'PARTITION_CHANGED_ORDER_OR_VALUES'
 assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<2**30
 report=dict(status='NATIVE_PURE_OVERLAY_INPUT_PREPARED_AND_ALL_VALUES_READ_BACK_NOT_PRODUCTION_ADOPTION',source=ref,source_row_groups=source.num_row_groups,parts=parts,rows=778,original_coordinate_fields_unchanged=True,full_logical_values_and_null_masks_exact=True,source_carriers={'2:0':dict(start=0,rows=778)},ordinary_cache_rewritten=False,raw_source_opens=0,factor_values_computed=0,effects=False)
 (HERE/'PREPARED_OVERLAY_READY.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in report.items() if k not in ['parts','source']},ensure_ascii=False))
if __name__=='__main__':main()
