"""Select approved source columns/months;no score,sign,rank,label or factor test."""
import csv,hashlib,json,math
from collections import Counter,defaultdict
from pathlib import Path
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent
BOARD=ROOT.parents[1]

def main():
    source=BOARD/'数据备份/OSAP_2026.10/公开数据/Firm Level Characteristics/Predictors.parquet'
    dest=ROOT/'derived/OSAP_first_pair_raw_2010_2025.parquet'
    fields=['permno','yyyymm','Mom12m','AssetGrowth'];f=pq.ParquetFile(source);counts=defaultdict(Counter);total=0
    with pq.ParquetWriter(dest,pa.schema([f.schema_arrow.field(n) for n in fields]),compression='zstd') as writer:
        for batch in f.iter_batches(columns=fields,batch_size=65536):
            table=pa.Table.from_batches([batch]);m=table['yyyymm']
            table=table.filter(pc.and_(pc.greater_equal(m,pa.scalar(201001,type=m.type)),pc.less_equal(m,pa.scalar(202512,type=m.type))))
            if not table.num_rows:continue
            writer.write_table(table);total+=table.num_rows
            for r in table.to_pylist():
                c=counts[r['yyyymm']];c['outer_union_rows']+=1
                a=r['Mom12m'];b=r['AssetGrowth'];fa=a is not None and math.isfinite(a);fb=b is not None and math.isfinite(b)
                c['Mom12m_finite']+=fa;c['AssetGrowth_finite']+=fb;c['both_finite']+=fa and fb
    coverage=[]
    for year in range(2010,2026):
        for month in range(1,13):
            m=year*100+month;c=counts[m]
            coverage.append(dict(yyyymm=m,**{k:c[k] for k in ['outer_union_rows','Mom12m_finite','AssetGrowth_finite','both_finite']},
              eligible_nasdaq_common_count=None,identity_bridge_verified=False,executable_total_wealth_labels_verified=False))
    with (ROOT/'derived/OSAP_pair_monthly_source_coverage.csv').open('w',newline='') as out:
        w=csv.DictWriter(out,fieldnames=list(coverage[0]));w.writeheader();w.writerows(coverage)
    result=dict(source_path=str(source.resolve()),source_fields=fields,months=[201001,202512],rows=total,months_emitted=len(coverage),
                output_sha256=hashlib.sha256(dest.read_bytes()).hexdigest(),output_bytes=dest.stat().st_size,
                counters={k:sum(r[k] for r in coverage) for k in ['outer_union_rows','Mom12m_finite','AssetGrowth_finite','both_finite']},
                raw_sign_policy='Unchanged author raw values;Sign not applied here;no normalization or factor statistic.',
                source_time_precision='calendar_month;no invented exact availability timestamps',
                limitations=['outer-union signal rows not historical eligible universe','no PERMNO/ticker/CIK bridge in file','no exchange or share-type fields','no open-to-open or action-aware forward labels','current2026 author snapshot,not original historical download vintages'])
    (ROOT/'derived/OSAP_pair_input_receipt.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(result,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
