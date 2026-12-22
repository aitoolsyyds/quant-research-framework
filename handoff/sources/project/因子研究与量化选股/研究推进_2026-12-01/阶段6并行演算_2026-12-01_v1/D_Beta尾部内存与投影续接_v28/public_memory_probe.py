import sys
sys.dont_write_bytecode=True
from pathlib import Path
import tempfile,os,subprocess,json
from datetime import datetime,date,timezone
import pyarrow as pa,pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent
schema=pa.schema([('permaticker',pa.int64()),('date',pa.date32()),('price_index_return',pa.float64()),('return_status',pa.uint8()),('field_issue_mask',pa.uint16()),('assumed_available_at',pa.timestamp('ns',tz='UTC')),('v16_file_ordinal',pa.uint64())])
with tempfile.TemporaryDirectory(dir=HERE)as d:
    root=Path(d);original=root/'seed.parquet'
    with pq.ParquetWriter(original,schema,compression='zstd',write_statistics=False)as writer:
        for i in range(277):
            writer.write_table(pa.Table.from_pylist([{'permaticker':1,'date':date(2000,1,1),'price_index_return':.1,'return_status':0,'field_issue_mask':0,'assumed_available_at':datetime(2000,2,1,tzinfo=timezone.utc),'v16_file_ordinal':i}],schema=schema))
    for i in range(384):os.link(original,root/f'fixture_{i:04}.parquet')
    # Generated immutable hardlinks only, no frozen research files touched.
    for mode in ['old','bounded']:
        command=[sys.executable,'-B',str(HERE/'benchmark_worker.py'),str(root),mode,'3',str(HERE/(mode+'_metadata_probe.json'))]
        with (HERE/(mode+'_metadata_probe.log')).open('wb')as log:code=subprocess.run(command,stdout=log,stderr=subprocess.STDOUT).returncode
        assert code==0,(mode,code)
a=json.loads((HERE/'old_metadata_probe.json').read_text());b=json.loads((HERE/'bounded_metadata_probe.json').read_text())
result={'status':'PASS'if b['peak_RSS']<a['peak_RSS']and b['reader']['parsed_highwater']<=4 else'ISSUES','old':{k:v for k,v in a.items()if k!='samples'},'bounded':{k:v for k,v in b.items()if k!='samples'},'mechanism':'Same384generatedpaths/same277RGfooters, separatefreshprocesses; readonlyhardlinks makepath-key cacheobjectsdistinct withoutcopyinglargefacts. RepeatedparsingCPUvsboundedheap isobserved.','real_data_reads':0}
(HERE/'memory_comparison.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result));assert result['status']=='PASS'
