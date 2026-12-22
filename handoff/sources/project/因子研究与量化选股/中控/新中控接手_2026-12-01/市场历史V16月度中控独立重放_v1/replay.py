from pathlib import Path
import json,hashlib,importlib.util,sys,resource,math,collections
from fractions import Fraction
import pyarrow as pa,pyarrow.parquet as pq
ROOT=Path.cwd(); H=Path(__file__).resolve().parent
P=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'; C=P/'C_V16月度完整性与有界数值QA_v1'; A=P/'A_市场历史共享输入_v16'
def read(p):return json.loads(p.read_text())
ready=read(C/'READY.json'); mb=(C/'delivery_manifest.json').read_bytes();assert hashlib.sha256(mb).hexdigest()==ready['manifest']['sha256']; manifest=json.loads(mb)
contract=read(A/'contract.json'); stage=Path(contract['stage5_reader']);sys.path.insert(0,str(stage.parent));spec=importlib.util.spec_from_file_location('root_market_stage5',stage);mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod);reader=mod.Stage5Reader()
decisions=[]
for sid,role,fields in contract['original_qualifications']:
 d=reader.read_for_use(sid,role,purpose='stage6_numeric_validation',**reader.guard_identity(),binding={'fields':fields},stage5_approval=contract['stage5_approval']);assert d.allowed;decisions.append(d.code)
ledger=read(C/'read_ledger.json'); pins=read(A/'delivery_manifest.json'); prod={x['path']:x for x in pins['production_files']}; rows=bytes_read=source_sum=classes=0;status=collections.Counter();pa.set_cpu_count(2);pa.set_io_thread_count(2)
for path,ref in sorted(ledger['files'].items()):
 if '/production/monthly/' not in path:continue
 pin=prod[path];assert ref['sha256']==pin['sha256'];data=Path(ref['checkpoint']).read_bytes();bytes_read+=len(data);assert bytes_read<=64*1024*1024
 assert len(data)==pin['bytes'] and hashlib.sha256(data).hexdigest()==pin['sha256'];pf=pq.ParquetFile(pa.BufferReader(data));prior=None;count=0;bucket=int(Path(path).stem.split('_')[-1])
 for batch in pf.iter_batches(batch_size=2048,use_threads=False):
  for r in batch.to_pylist():
   pid=r['permaticker'];month=r['month'];key=pid,month;assert pid%64==bucket
   if prior is None or prior['permaticker']!=pid:
    if prior is not None:assert key>(prior['permaticker'],prior['month'])
    count=1;origin=r['first_observed_date'];classes+=1;expected_status=1
   else:
    assert key>(prior['permaticker'],prior['month']);count+=1
    a,b=map(int,month.split('-'));x,y=map(int,prior['month'].split('-'))
    assert (a*12+b)-(x*12+y)==1
    assert r['endpoint_field_issue_mask']&800==0 and prior['endpoint_field_issue_mask']&800==0
    assert r['last_observed_closeadj']>0 and prior['last_observed_closeadj']>0
    expect=float(Fraction(r['last_observed_closeadj'])/Fraction(prior['last_observed_closeadj']))-1
    assert expect==r['monthly_price_index_return_last_observed'];expected_status=0
   assert r['monthly_return_status']==expected_status
   if expected_status==1:assert r['monthly_price_index_return_last_observed'] is None
   assert r['source_observed_month_row'] and r['source_daily_rows']>0
   assert str(r['first_observed_date'])[:7]==str(r['last_observed_date'])[:7]==month
   assert str(r['vendor_history_origin'])==str(origin) and r['vendor_observed_month_count']==count
   assert r['vendor_left_censored']==(str(origin)=='1997-12-31')
   assert r['nominal_price_quality_ready'] and r['last_observed_closeunadj']>0
   assert str(r['last_observed_date'])<='2020-12-31'
   assert r['assumed_available_at'].isoformat()<='2021-01-04T21:00:00+00:00'
   rows+=1;source_sum+=r['source_daily_rows'];status[str(expected_status)]+=1;prior=r
  assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<=536870912
 del data,pf
assert (rows,source_sum,classes,bytes_read)==(1723735,35797987,16969,57458366)
result=dict(status='PASS_CONTROLLER_ALL_MONTHLY_CHECKPOINT_ARITHMETIC_AND_KEYS',rows=rows,source_daily_sum=source_sum,classes=classes,status_counts=dict(status),checkpoint_bytes_read=bytes_read,original_source_reads=0,A_payload_reopens=0,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,stage5_decisions=decisions,C_manifest_sha256=ready['manifest']['sha256'],scope='Independent exactFraction monthly adjacentendpoint calculation and sortedkeys/count/age/clockdomain; not all dailyendpoint source verification; no claim all35m dailyvalues or exactPIT or wealth')
(H/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))
