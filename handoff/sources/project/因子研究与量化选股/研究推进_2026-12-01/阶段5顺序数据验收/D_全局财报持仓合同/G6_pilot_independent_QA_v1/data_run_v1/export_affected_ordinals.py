"""Compressed QA locator list from committed facts/quality only; no source reads."""
import json,sys
from pathlib import Path
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
A=P.parents[2]/'全局公共清洗多表扩展_v3'
target=P/'affected_zero_flags.parquet'
if target.exists():raise FileExistsError('Keep existing locator list; do not overwrite')
schema=pa.schema([('table',pa.string()),('field',pa.string()),('parquet_physical_ordinal',pa.int64())])
blocks=[];pending=0;total=0;counts=[]
with pq.ParquetWriter(target,schema,compression='zstd',use_dictionary=['table','field'])as writer:
    for table in ['holdings','holdings_ticker','holdings_investor']:
        root=A/'production/tables'/table;spec=json.loads((root/'spec.json').read_text());state=json.loads((root/'state.json').read_text())
        fields=[f['name']for f in spec['fields']if 'reports1decimal'in f.get('precision_contract','')and f['scale_power10']-1>=1]
        counter={n:0 for n in fields}
        for part in state['committed_parts']:
            facts=pq.ParquetFile(root/part['facts']['path']).iter_batches(batch_size=2048,columns=['parquet_physical_ordinal',*fields],use_threads=False)
            quality=pq.ParquetFile(root/part['quality']['path']).iter_batches(batch_size=2048,columns=['context__'+n+'__SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED'for n in fields],use_threads=False)
            for f,q in zip(facts,quality,strict=True):
                for n in fields:
                    flag=pc.equal(q.column(q.schema.get_field_index('context__'+n+'__SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED')),1)
                    v=f.column(f.schema.get_field_index(n));assert int(pc.sum(pc.cast(pc.and_(flag,pc.invert(pc.fill_null(pc.equal(v,0),False))),pa.int64())).as_py()or 0)==0
                    ordinal=pc.filter(f.column(0),flag);rows=len(ordinal)
                    if not rows:continue
                    blocks.append(pa.table({'table':pa.array([table]*rows),'field':pa.array([n]*rows),'parquet_physical_ordinal':ordinal},schema=schema))
                    counter[n]+=rows;pending+=rows;total+=rows
                    if pending>=100000:
                        writer.write_table(pa.concat_tables(blocks),row_group_size=65536);blocks=[];pending=0
        counts.append({'table':table,'per_field':counter,'false_positive_flags':sum(counter.values())})
    if blocks:writer.write_table(pa.concat_tables(blocks),row_group_size=65536)
assert total==3023012 and pq.ParquetFile(target).metadata.num_rows==total
summary=json.loads((P/'summary.json').read_text())
actual_zero={r['table']:{n:f.get('zero',0)for n,f in r['field_quality'].items()if 'numeric_valid'in f}for r in summary['tables']}
result={'locator_file':str(target),'rows':total,'keys':['table','field','parquet_physical_ordinal'],'source_ordinal_namespace':'zero-based originalsourceParquet within eachtable','selection':'actualcontext2007flag and independentlymatchednumericzero;eachflagcellone locator','ordering':'table/committedpart/batch/field/ordinal;notgloballexicographic','counts':counts,'actual_valid_numeric_zero_counts':actual_zero,'actual_valid_numeric_zero_total':sum(sum(v.values())for v in actual_zero.values()),'true_nonzero_resolution_difference_cells':0,'null_flagged_cells':0,'source_body_RG_reads_this_script':0,'full_source_or_purpose_pass':False}
(P/'affected_ordinal_manifest.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'locator_rows':total,'locator_bytes':target.stat().st_size,'valid_numeric_zero_total':result['actual_valid_numeric_zero_total'],'nonzero_precision_differences':0}))
