"""Bounded real-source interface tests; exactly two typed rowgroups read once."""
import importlib.util,json,sys
from datetime import datetime,timezone
from pathlib import Path
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from legacy_stocks import LegacyStocks,exact_native
D=Path(__file__).resolve().parent
F=['ticker','date','close','closeadj','closeunadj','volume','field_issue_mask','zero_volume','bar_close_at','source_snapshot_id','source_table','source_file_id','parquet_physical_ordinal','source_row_group','source_row_offset','csv_logical_ordinal','native_security_id','candidate_native_security_id','native_key_state','legacy_permaticker','security_id','published_at','available_at','assumed_available_at','availability_model_id','source_product_key','ordinary_observation_ready','quarantine_reason','row_issue_mask']
COLS=['ticker','date','close','closeadj','closeunadj','volume','field_issue_mask','zero_volume','bar_close_at','permaticker','source_row_id','lastupdated','available_at']
class CachedBounded(LegacyStocks):
 def __init__(self):
  super().__init__();self.cache={};self.actual_reads=[]
 def _read(self,part,groups,columns,batch_size):
  for rg in groups:
   key=(part['path'],rg)
   if key not in self.cache:
    assert len(self.actual_reads)<4
    self.cache[key]=pa.Table.from_batches(list(super()._read(part,[rg],COLS,32768)))
    self.actual_reads.append({'path':part['path'],'row_group':rg,'columns':COLS,'rows':len(self.cache[key])})
   yield from self.cache[key].select(columns).to_batches(max_chunksize=batch_size)

x=CachedBounded();selection={'bucket_02.parquet':[0],'quarantine.parquet':[0]};checks=[]
def query(**kwargs):
 batches=list(x.iter_batches(F,row_group_selection=selection,**kwargs))
 return pa.Table.from_batches(batches) if batches else None
allrows=query(batch_size=8192);assert len(allrows)==65536+1289;checks.append('two-rowgroup all-row denominator retained')
assert allrows['published_at'].null_count==len(allrows) and allrows['available_at'].null_count==len(allrows) and allrows['csv_logical_ordinal'].null_count==len(allrows)
assert allrows['assumed_available_at'].null_count==0 and len(set(allrows['availability_model_id'].to_pylist()))==1
checks.append('actual NULL times separated from explicit assumption model')
parts={Path(p['path']).name:p for p in x.spec['parts']};qraw=x.cache[(parts['quarantine.parquet']['path'],0)];qout=allrows.slice(65536)
assert qout['parquet_physical_ordinal'].to_pylist()==qraw['source_row_id'].to_pylist()
for field in ['ticker','date','close','closeadj','closeunadj','volume','field_issue_mask','zero_volume']:
 assert qout[field].equals(qraw[field]);assert allrows.slice(0,65536)[field].equals(x.cache[(parts['bucket_02.parquet']['path'],0)][field])
checks.append('all sampled original values unchanged including three price bases/volume/quality/source keys')
assert qout.filter(pc.is_valid(qout['native_security_id'])).num_rows==1234
pre=qout.filter(pc.is_null(qout['native_security_id']));assert len(pre)==55 and pre['security_id'].null_count==55 and pre['candidate_native_security_id'].null_count==0
assert set(pre['native_key_state'].to_pylist())=={'UNRESOLVED_PREUNIT'}
checks.append('overlay supplies1234 identities without appending;55 preunit facts retain only candidates')
# Exact native filter returns only accepted identities; candidate matches never qualify.
for pid,expected,start in [(641563,639,'2024-05-13'),(641950,595,'2024-07-17')]:
 t=query(native_keys=['SHARADAR:'+str(pid)]);assert len(t)==expected and set(t['native_security_id'].to_pylist())=={pid}
 assert min(t['date'].to_pylist()).isoformat()==start
 assert t['legacy_permaticker'].null_count==len(t)
checks.append('both overlay classes native-filtered;ordinary separation starts enforced by accepted ordinal supplement')
ordinary=allrows.filter(pc.equal(allrows['native_security_id'],196290));assert len(ordinary)>0
row=ordinary.slice(0,1).to_pylist()[0];key=(row['ticker'],row['date'])
t=query(native_keys=[196290],start=key[1],end=key[1]);assert len(t)==1 and t['close'][0].as_py()==row['close']
product=query(product_keys=[key]);assert len(product)==1 and product['parquet_physical_ordinal'][0].as_py()==row['parquet_physical_ordinal']
checks.append('ordinary native/date/product-key filters preserve source values')
clock=row['assumed_available_at'];at=query(product_keys=[key],as_of=clock,availability_policy='assumed_model',model_id=x.spec['availability_model_id']);assert len(at)==1
assert query(product_keys=[key],as_of=clock,availability_policy='verified_only') is None
assert query(product_keys=[key],as_of=clock.replace(year=1990),availability_policy='assumed_model',model_id=x.spec['availability_model_id']) is None
checks.append('as_of verified-only returns none;assumption consumption needs exact model and respects clock')
# Source footer prefix is independent of typed rowgroup layout.
prefix=x.spec['source_row_group_prefix'];loc=x.locate([0,prefix[1]-1,prefix[1],prefix[-1]-1]).to_pylist()
assert [(r['source_row_group'],r['source_row_offset']) for r in loc]==[(0,0),(0,prefix[1]-1),(1,0),(371,prefix[-1]-prefix[-2]-1)]
checks.append('source physical RG/offset boundary locators from source footer;CSV NULL')
rejections=[]
for name,kw in [('empty_fields',{'fields':[]}),('naive_clock',{'as_of':datetime(2024,1,1)}),('model_missing',{'as_of':clock,'availability_policy':'assumed_model'}),('bad_native_unicode',{'native_keys':['SHARADAR:1٢']}),('candidate_not_native',{'native_keys':[True]}),('bad_date',{'start':'2024-02-30'}),('unknown_field',{'fields':['permaticker']}),('duplicate_rg',{'row_group_selection':{'bucket_02.parquet':[0,0]}})]:
 try:
  args={'fields':F,'row_group_selection':selection};args.update(kw);list(x.iter_batches(**args))
 except (ValueError,OverflowError):rejections.append(name)
assert len(rejections)==8;checks.append('invalid API inputs rejected locally')
# Execute accepted B API code on the same bounded cached Arrow projection.
# pq backend is patched ONLY in this test to avoid its full bucket scan.
module=importlib.util.spec_from_file_location('B_reader_policy',x.spec['bindings']['B_bottom_reader']['path']);b=importlib.util.module_from_spec(module);module.loader.exec_module(b)
original_read=pq.read_table
backend_calls=[]
def bounded_backend(path,columns=None,filters=None,**kwargs):
 assert Path(path)==Path(parts['bucket_02.parquet']['path']);t=x.cache[(str(Path(path)),0)];backend_calls.append({'path':str(path),'filters':str(filters),'scope':'cached real rowgroup0 only'})
 for field,op,value in filters or []:
  fn={'=':pc.equal,'>=':pc.greater_equal,'<=':pc.less_equal}[op];t=t.filter(fn(t[field],pa.scalar(value)))
 return t.select([c for c in columns if c in t.column_names]) if columns else t
pq.read_table=bounded_backend
try:
 old=b.read_security(Path(parts['bucket_02.parquet']['path']).parent,196290,start=key[1],end=key[1],columns=['close','closeadj','closeunadj','volume'])
finally:pq.read_table=original_read
assert len(old)==1
for field in ['close','closeadj','closeunadj','volume','field_issue_mask','source_row_id']:
 expected=row['parquet_physical_ordinal'] if field=='source_row_id' else row[field]
 assert old.iloc[0][field]==expected
assert old.iloc[0]['available_at']==row['assumed_available_at']
checks.append('accepted B read_security API transformation matches same real bounded subset;full parquet IO deliberately not called')
# Independent B quality bit policy, including fixtures for every field, OHLC,calendar bits,zero volume.
flag=pa.table({'field_issue_mask':pa.array([0]+[1<<i for i in range(10)],pa.uint16())})
for fields in [['close'],['closeadj','closeunadj'],['open'],['volume']]:
 bits={'open':0,'high':1,'low':2,'close':3,'volume':4,'closeadj':5,'closeunadj':6};mask=(1<<8)|(1<<9)
 for f in fields:mask|=1<<bits[f]
 if set(fields)&{'open','high','low'}:mask|=1<<7
 assert x.purpose_field_quality(flag,fields).to_pylist()==[(v&mask)==0 for v in flag['field_issue_mask'].to_pylist()]
checks.append('B purpose quality policy preserved;zero volume alone not rejected;no fills claimed')
assert len(x.actual_reads)==2
# Save sparse evidence, not a shadow price store.
samples=[row]
for pid in [641563,641950]:
 t=qout.filter(pc.equal(qout['native_security_id'],pid));samples.extend([t.slice(0,1).to_pylist()[0],t.slice(len(t)-1,1).to_pylist()[0]])
samples.extend([pre.slice(0,1).to_pylist()[0],pre.slice(len(pre)-1,1).to_pylist()[0]])
(D/'local_real_samples.json').write_text(json.dumps(samples,ensure_ascii=False,indent=2,default=str)+'\n')
r={'status':'PASS_BOUNDED_COMPONENT_TESTS','checks':checks,'rejections':rejections,'actual_typed_rowgroup_reads':x.actual_reads,'production_read_branch_executed':True,'production_io_trace':x.io_trace,'task_total_typed_rowgroup_reads_including_prior_attempt':4,'actual_typed_rows_read':sum(v['rows'] for v in x.actual_reads),'bounded_query_rows':len(allrows),'B_API_comparison_scope':backend_calls,'B_full_IO_reader_integration_tested':False,'source_original_stocks_body_read':False,'full_ordinal_projection_repeated':False,'A_catalog_registration_executed':False,'environment':{'python':sys.version,'pyarrow':pa.__version__},'not_claimed':['full45m new interface execution','A storage public dispatcher loads this adapter','new historical identity or published_time certification']}
(D/'test_result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2,default=str)+'\n');print(json.dumps(r,ensure_ascii=False,default=str))
