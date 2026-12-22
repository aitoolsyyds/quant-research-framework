"""First3 rows/table comparison fingerprint. Does not compute research signals."""
from pathlib import Path
from datetime import date,datetime
from decimal import Decimal
import argparse,hashlib,json,sys,time
sys.dont_write_bytecode=True
HERE=Path(__file__).resolve().parent
ORIGINAL=Path('/Users/LOCAL_USER/Documents/项目/量化研究')
parser=argparse.ArgumentParser();parser.add_argument('--project',type=Path,required=True);parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
project=args.project.resolve();restored=project!=ORIGINAL
stage=project/'因子研究与量化选股/研究推进_2026-12-01/阶段5顺序数据验收';allowed_software=[ORIGINAL/'.venv-qlib',ORIGINAL/'因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/environment/.venv']
sys.path.append(str(allowed_software[1]/'lib/python3.12/site-packages'))
sys.path.insert(0,str(stage/'A_阶段5统一入口收尾_v1'))
trace=[];denied=[]
def validate_path(value,kind):
    if not isinstance(value,(str,bytes,Path)):return
    p=Path(value).resolve()
    if restored and p.is_relative_to(ORIGINAL) and not p.is_relative_to(project) and not p.is_relative_to(HERE) and not any(p.is_relative_to(x) for x in allowed_software):
        denied.append({'path':str(p),'kind':kind});raise PermissionError('original project access denied: '+str(p))
    if kind=='arrow':trace.append(str(p))
def audit(event,values):
    if event=='open' and values:validate_path(values[0],'python-open')
if restored:sys.addaudithook(audit)
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.dataset as ds
original_pf=pq.ParquetFile;original_dataset=ds.dataset
class TracedParquetFile(original_pf):
    def __init__(self,source,*a,**k):validate_path(source,'arrow');super().__init__(source,*a,**k)
def dataset(source,*a,**k):
    for path in source if isinstance(source,(list,tuple)) else [source]:validate_path(path,'arrow')
    return original_dataset(source,*a,**k)
pq.ParquetFile=TracedParquetFile;ds.dataset=dataset
from reader import Stage5Reader
started=time.monotonic();r=Stage5Reader();results=[]
def normalized(value):
    if isinstance(value,Decimal):return {'decimal':str(value)}
    if isinstance(value,(datetime,date)):return value.isoformat()
    if isinstance(value,bytes):return {'bytes_hex':value.hex()}
    raise TypeError(type(value).__name__)
for table,entry in r.catalog['tables'].items():
    names=[x['source_field'] for x in r.field_contracts(table)]
    columns=names+['parquet_physical_ordinal','row_issue_mask','published_at','available_at']
    kwargs={'max_batch_rows':3,'max_batch_bytes':16*1024**2,'max_total_rows':3,'max_total_bytes':16*1024**2}
    if table=='stocks':kwargs['row_group_selection']={'bucket_00.parquet':[0]}
    else:kwargs['filters']=[('parquet_physical_ordinal','<=',2)]
    it=r.iter_facts(table,columns,**kwargs)
    batch=next(it);it.close()
    assert len(batch)==3 and batch['published_at'].null_count==3 and batch['available_at'].null_count==3
    cells=json.dumps(batch.to_pylist(),sort_keys=True,ensure_ascii=False,default=normalized).encode()
    md=batch.schema.metadata or {}
    results.append({'table':table,'rows':len(batch),'source_fields':len(names),'compared_cells':len(batch)*len(columns),'source_cells':len(batch)*len(names),'columns':columns,'types':[str(f.type) for f in batch.schema],'values_sha256':hashlib.sha256(cells).hexdigest(),'quality_route':md.get(b'quality_route',b'').decode(),'quality_generation':md.get(b'quality_generation',b'').decode(),'actual_times_all_NULL':True,'status':'PASS_READ_EXACT_TYPED'})
# Current Arrow SQL guard must stay explicit for Decimal256.
field=next(f for f in r.field_contracts('metrics') if f['SQL_support']=='ARROW_ONLY_DECIMAL256')['source_field']
try:r.require_sql_exact('metrics',[field]);raise AssertionError('Decimal256 guard absent')
except TypeError as e:guard=str(e)
output={'status':'PASS_BOUNDED_READ_PATH_GATES','restored':restored,'project':str(project),'results':results,'rows':sum(x['rows'] for x in results),'source_cells':sum(x['source_cells'] for x in results),'compared_cells':sum(x['compared_cells'] for x in results),'arrow_data_paths':sorted(set(trace)),'denied_original_access_attempts':denied,'Decimal256_SQL_guard':guard,'path_policy':'Python open audit and Arrow ParquetFile/dataset path gates; not an OS-wide sandbox. Only restored project and explicit installed software paths permitted.','no_factors_labels_effects':True,'elapsed_seconds':time.monotonic()-started}
args.output.write_text(json.dumps(output,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:output[k] for k in ['status','restored','rows','source_cells','compared_cells','elapsed_seconds']},ensure_ascii=False))
