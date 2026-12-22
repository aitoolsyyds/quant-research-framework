from pathlib import Path
from datetime import datetime,timezone
import sys,json,importlib.util
import pyarrow as pa,pyarrow.parquet as pq
from qa_engine import run_answers
from qa_runtime import Meter,Boundary,StopQA
P=Path(__file__).resolve().parent;F=P/'public_crossbucket';F.mkdir(exist_ok=False)
base=P/'public_fixture';data=pq.read_table(base/'daily.parquet');qrow=data.slice(0,1).to_pylist()[0];qrow['v16_file_ordinal']=0;p=F/'duplicate_other_bucket.parquet';pq.write_table(pa.Table.from_pylist([qrow],schema=data.schema),p)
import hashlib
pin=lambda p:dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
q=dict(domain='D_LOSSLESS_DAILY_PROJECTION',key='daily_0_0',bucket=0,source_RG=0,rows=66,source_reference=dict(RG=dict(file_row_start=0,row_group=0)),partitions=[dict(month=m,row_group=i,rows=22)for i,m in enumerate(['2020-10','2020-11','2020-12'])],**pin(base/'daily.parquet'))
z=dict(domain='D_LOSSLESS_DAILY_PROJECTION',key='daily_1_0',bucket=1,source_RG=0,rows=1,source_reference=dict(RG=dict(file_row_start=0,row_group=0)),partitions=[dict(month='2020-10',row_group=0,rows=1)],**pin(p));h=dict(domain='ACCEPTED_LAST120_MONTHLY',bucket=0,**pin(base/'history.parquet'));target=dict(domain='ACCEPTED_TARGET_KEYS_ONLY_NOT_AGE_VALUES',**pin(base/'target.json'));root=F/'run';root.mkdir();m=Meter(dict(payload=1000000,control=1000000,checkpoint=1000000,combined=3000000),root,[],F/'unused');m.authorized=True;bd=Boundary(root,{},m)
sp=importlib.util.spec_from_file_location('independent',Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_D27全参考域Beta独立QA准备_v1/preparation_v2/independent_math.py'));math=importlib.util.module_from_spec(sp);sp.loader.exec_module(math)
config=dict(source_files=2,monthly_files=1,decision='2021-01-04T21:00:00+00:00',daily_schema={f.name:str(f.type)for f in data.schema},daily_rows=67,namespace=22,RSS=1073741824,targets=2);cal=[dict(session_date=d,close=d+'T21:00:00+00:00')for d in ['2020-11-02','2020-12-01','2021-01-04']]
try:run_answers(dict(files=[q,z,h,target]),root,m,config,cal,math,bd)
except StopQA as e:assert str(e)=='DUPLICATE_CLASS_DATE_GLOBAL'
else:raise AssertionError('CROSSBUCKET_DUP_ALLOWED')
(P/'crossbucket_result.json').write_text(json.dumps(dict(status='PASS_GLOBAL_DUPLICATE_CLASS_DATE_REJECTION_ACROSS_BUCKETS',real_body_reads=0,source_fixtures_only=True),indent=2)+'\n');print('PASS_GLOBAL_DUP')
