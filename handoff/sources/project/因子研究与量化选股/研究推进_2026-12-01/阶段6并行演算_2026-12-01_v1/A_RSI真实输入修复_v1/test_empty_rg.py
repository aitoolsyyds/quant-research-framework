from pathlib import Path
import importlib.util,types,json,tempfile,pyarrow as pa
from empty_rg_adapter import repaired_adapter
H=Path(__file__).resolve().parent;R=H.parents[2];code=R/'研究推进_2026-12-01/阶段5顺序数据验收/G2_既有行情注册适配_v1/legacy_stocks.py';s=importlib.util.spec_from_file_location('fixture_frozen_G2',code);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
checks=[];opens=[]
class ForbiddenParquet:
 def __init__(self,*a,**kw):opens.append(str(a[0]));raise RuntimeError('BODY_FORBIDDEN_FIXTURE')
m.pq=types.SimpleNamespace(ParquetFile=ForbiddenParquet)
with tempfile.TemporaryDirectory(dir=H,prefix='empty_rg_fixture_') as t:
 p=Path(t)/'quarantine.parquet';p.write_bytes(b'notparquet');st=p.stat();part={'path':str(p),'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'row_groups':1,'kind':'quarantine'};base=m.LegacyStocks.__new__(m.LegacyStocks);base.io_trace=[]
 try:list(base._read(part,[],['close'],2))
 except RuntimeError:checks.append('old empty selection opens body reproduced with artificial file')
 assert len(opens)==1;opens.clear();cls=repaired_adapter(m.LegacyStocks);a=cls.__new__(cls);a.io_trace=[];a.spec={'parts':[part],'availability_model_id':'fixture-assumption','facts_rows':1}
 assert list(a.iter_batches(fields=['close'],row_group_selection={},availability_policy='assumed_model',model_id='fixture-assumption'))==[] and not opens;checks.append('repaired empty quarantine: stat validated, zero body opens')
 for name,kw in [('invalid field',{'fields':['unknown']}),('wrong model',{'availability_policy':'assumed_model','model_id':'bad'}),('invalid RG',{'row_group_selection':{'quarantine.parquet':[9]}}),('duplicate RG',{'row_group_selection':{'quarantine.parquet':[0,0]}}),('bad native',{'native_keys':['unknown']}),('bad dates',{'start':'2020-02-01','end':'2020-01-01'}),('naive asof',{'as_of':'2021-01-04T21:00:00'}),('batch invalid',{'batch_size':0})]:
  args={'fields':['close'],'row_group_selection':{}};args.update(kw)
  try:list(a.iter_batches(**args))
  except ValueError:checks.append(name+' guard remains before body')
  else:raise AssertionError(name)
  assert not opens
 try:list(a._read(dict(part,bytes=part['bytes']+1),[],['close'],2))
 except ValueError:checks.append('empty RG source-stat drift still rejected')
 else:raise AssertionError('empty drift bypass')
 masks=pa.table({'field_issue_mask':pa.array([0,8,256,512,776],pa.uint16())});assert a.purpose_field_quality(masks,['close']).to_pylist()==[True,False,False,False,False];checks.append('purpose close mask776 unchanged')
 try:list(a._read(part,[0],['close'],2))
 except RuntimeError:checks.append('nonempty selection still requires actual body, not silently skipped')
 else:raise AssertionError('nonempty skipped')
report={'status':'PASS_LOCAL_EMPTY_RG_REPAIR_ARTIFICIAL_ONLY','checks':checks,'count':len(checks),'real_source_body_reads':0,'RSI_values':0};(H/'empty_rg_validation.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(report,ensure_ascii=False))
