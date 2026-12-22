import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import date,datetime,timezone
import tempfile,json,math
import pyarrow as pa,pyarrow.parquet as pq
from unittest.mock import patch
from footer_reader import RawFooterReader
from block_consumer import make_index,blocks,consume_block
HERE=Path(__file__).resolve().parent;sys.path.insert(0,str(Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_Beta全范围实际runner_v27')));from support import Counted,Meter
with tempfile.TemporaryDirectory(dir=HERE)as d:
    root=Path(d);parts=[];clocks={f'2020-{m:02}':datetime(2020,m+1,1,21,tzinfo=timezone.utc)for m in range(1,7)}
    schema=pa.schema([('permaticker',pa.int64()),('date',pa.date32()),('price_index_return',pa.float64()),('return_status',pa.uint8()),('field_issue_mask',pa.uint16()),('assumed_available_at',pa.timestamp('ns',tz='UTC')),('v16_file_ordinal',pa.uint64())])
    for k in range(4):
        path=root/f'fixture_{k}.parquet';subs=[]
        with pq.ParquetWriter(path,schema,write_statistics=False,compression='zstd')as w:
            for m in range(1,7):
                rows=[]
                for j in range(10):
                    rank=k*10+j;v=-.8 if rank==0 else-.4 if rank==1 else .1;status=99 if m==3 and rank==30 else 0
                    rows.append({'permaticker':k+1,'date':date(2020,m,j+1),'price_index_return':v,'return_status':status,'field_issue_mask':0,'assumed_available_at':clocks[f'2020-{m:02}'],'v16_file_ordinal':(m-1)*10+j})
                w.write_table(pa.Table.from_pylist(rows,schema=schema));subs.append({'month':f'2020-{m:02}','row_group':m-1,'rows':10})
        parts.append({'key':str(k),'bucket':k,'path':str(path),'partitions':subs})
    index,files=make_index(parts);paths=[x['path']for x in parts];original=Path.open;results={};metrics={}
    for size in [1,3]:
        reader=RawFooterReader(paths,parsed_limit=2,allow_body=True);meter=Meter(10000000,{p:10000000 for p in paths})
        def traced(path,*a,**kw):
            key=str(path.resolve())
            return Counted(path,meter,key)if key in paths else original(path,*a,**kw)
        with patch.object(Path,'open',traced):
            value={}
            for group in blocks(index,max_months=size):value.update(consume_block(index,files,group['months'],clocks,reader))
        results[size]=value;metrics[size]={'reader':reader.report(),'file_transfer_bytes':meter.total}
    for month in index:
        a,b=results[1][month],results[3][month]
        for key in ['value','status','population_rows','valid_rows','held_rows','reason_counts','locator_partitions']:assert a[key]==b[key],(month,key)
        assert a['population_rows']==40
        if month=='2020-03':assert a['status']=='HELD_REFERENCE_MONTH'and a['held_rows']==1
        else:assert abs(float(a['value'])-math.log(2)/2)<1e-14 and a['n']==2
    assert metrics[1]['file_transfer_bytes']==metrics[3]['file_transfer_bytes']
    assert metrics[3]['reader']['parse_calls']<metrics[1]['reader']['parse_calls']
    blocked=RawFooterReader(paths)
    try:list(blocked.batches(paths[0],[0]))
    except PermissionError:denied=True
    else:raise AssertionError('metadata-only reader body allowed')
    result={'status':'PASS','months':6,'full_candidate_rows':240,'known_literal_log2_reference':True,'unknown_month_held_with_all40rows':True,'one_vs_three_month_math_policy_locator_equal':True,'same_file_IO':True,'metrics':metrics,'metadata_only_body_denied':denied,'real_spool_body_reads':0}
    (HERE/'block_fixture_result.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
