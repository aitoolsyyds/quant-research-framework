from pathlib import Path
import json,sys,datetime,copy,dataclasses,math,resource
sys.dont_write_bytecode=True
from dispatcher import Calculator,ArtificialPacket
from oracle import expected
H=Path(__file__).resolve().parent
import pyarrow.parquet as pq,pyarrow.dataset as ds
source_read_attempts=[]
def forbidden(*a,**kw):
 source_read_attempts.append('forbidden_body_read');raise AssertionError('SOURCE_BODY_READ_FORBIDDEN')
pq.read_table=forbidden;pq.ParquetFile=forbidden;ds.dataset=forbidden
c=Calculator();ids=tuple('SHARADAR:'+str(i+1)for i in range(12));cal=tuple('2020-01-'+str(i).zfill(2)for i in [2,3,6,7,8,9,10]);cl=tuple(d+'T21:00:00+00:00'for d in cal);av=cl[1:]+('2020-01-13T21:00:00+00:00',)
def packet(sid):
 fields=[f.split('.')[1]for f in c.policy['entries'][sid]['fields']];rows=[]
 for n in ids:
  for i,d in enumerate(cal):
   k=int(n.split(':')[1]);cv=float(20+(k%3)*2+(i%3));values={'close':cv,'open':float(20+(k%3)*2),'high':cv+2,'low':18.,'volume':float((i%3)*10)}
   values={f:values[f]for f in fields};valid={f:True for f in fields}
   if k==12 and i==3:values[fields[0]]=None;valid[fields[0]]=False
   rows.append({'origin':'ARTIFICIAL','security_id':n,'session_date':d,'snapshot':'fixture-v1','bar_close_at':cl[i],'assumed_available_at':av[i],'values':values,'valid':valid})
 pool={'origin':'ARTIFICIAL','version':'fixture-full12-v1','eligible_by_date':{d:list(ids)for d in cal},'snapshot':'fixture-v1','model_id':'fixture-next-session-close'}
 return ArtificialPacket(tuple(rows),cal,cl,av,ids,'fixture-v1','fixture-next-session-close',c.policy['price_unit'],c.policy['volume_unit'],pool_manifest=pool)
checks=[];compared=0
for sid in c.policy['entries']:
 p=packet(sid);r=c.request(sid);a=c.calculate(r,p,chunk_rows=1);b=c.calculate(r,p,chunk_rows=17);assert a==b
 want=expected(sid,p.rows,ids,cal)
 for x in a:
  e=want[x['security_id'],x['period_id']];assert (e is None and x['raw']is None)or(e is not None and x['raw']is not None and abs(x['raw']-float(e))<=1e-12+1e-12*abs(float(e)))
  if sid=='FORMULAIC101:033':assert x['full_denominator']==12 and x['valid_denominator']==(11 if x['period_id']==cal[3]else 12)
 compared+=len(a);checks.append({'source_id':sid,'case':'84outputs_Fraction_oracle_and_chunk1vs17','pass':True})
 def reject(name,rr=r,pp=p):
  try:c.calculate(rr,pp)
  except (ValueError,KeyError,TypeError)as e:checks.append({'source_id':sid,'case':name,'pass':True,'error':str(e)});return
  raise AssertionError('accepted '+name)
 for field,value in [('source_version','WRONG'),('role','inReal'),('input_frequency','weekly'),('score_frequency','monthly'),('parameters',{'N':999}),('fields',('stocks.closeadj',))]:reject(field,dataclasses.replace(r,**{field:value}))
 reject('REAL_not_artificial',pp=dataclasses.replace(p,origin='REAL'))
 reject('wrong_unit',pp=dataclasses.replace(p,price_unit='USD/nominal_share'))
 rr=list(copy.deepcopy(p.rows));rr[0]['future_label']=1;reject('future_column',pp=dataclasses.replace(p,rows=tuple(rr)))
 rr=list(copy.deepcopy(p.rows));rr[0]['security_id']='SHARADAR:1٢';reject('unicode_native',pp=dataclasses.replace(p,rows=tuple(rr)))
 reject('missing_grid_key',pp=dataclasses.replace(p,rows=p.rows[1:]))
 rr=list(copy.deepcopy(p.rows));rr[0]['assumed_available_at']='2020-01-02T20:00:00+00:00';reject('false_early_clock',pp=dataclasses.replace(p,rows=tuple(rr)))
 # Input transport order must not change rank or any pointwise/time-series answer.
 z=c.calculate(r,dataclasses.replace(p,rows=tuple(reversed(p.rows))))
 assert z==a;checks.append({'source_id':sid,'case':'row_permutation_invariance','pass':True})
 if sid=='FORMULAIC101:033':
  pm=copy.deepcopy(p.pool_manifest);pm['eligible_by_date'][cal[-1]]=list(ids[:-1]);reject('pool_incomplete',pp=dataclasses.replace(p,pool_manifest=pm))
# Domain-specific invalid rows remain, zero volume is legal, all-invalid CS denominator=0.
for sid in c.policy['entries']:
 p=packet(sid);rr=list(copy.deepcopy(p.rows));first=next(iter(rr[0]['values']));rr[0]['values'][first]=float('nan')
 z=c.calculate(c.request(sid),dataclasses.replace(p,rows=tuple(rr)));assert z[0]['raw']is None
 checks.append({'source_id':sid,'case':'nonfinite_kept_invalid_not_dropped','pass':True})
p=packet('FORMULAIC101:033');rr=list(copy.deepcopy(p.rows))
for row in rr:
 for f in row['valid']:row['valid'][f]=False
z=c.calculate(c.request('FORMULAIC101:033'),dataclasses.replace(p,rows=tuple(rr)))
assert len(z)==84 and all(x['raw']is None and x['full_denominator']==12 and x['valid_denominator']==0 for x in z)
checks.append({'source_id':'FORMULAIC101:033','case':'all_invalid_pool_12_over0_kept','pass':True})
p=packet('FORMULAIC101:101');rr=list(copy.deepcopy(p.rows));rr[0]['values']['high']=1.
z=c.calculate(c.request('FORMULAIC101:101'),dataclasses.replace(p,rows=tuple(rr)));assert z[0]['reason']=='OHLC_RELATION_INVALID'
checks.append({'source_id':'FORMULAIC101:101','case':'OHLC_relation_invalid','pass':True})
p=packet('FORMULAIC101:012');z=c.calculate(c.request('FORMULAIC101:012'),p)
assert z[1]['validity']=='VALID' # previous volume=0 is legal, not missing
checks.append({'source_id':'FORMULAIC101:012','case':'zero_volume_legal','pass':True})
# Native source time-rank min1/ties/NaNs explicitly differs from CS semantics.
p=packet('QLIB::RANK');a=c.calculate(c.request('QLIB::RANK'),p);assert a[0]['raw']==1.;assert all('score'not in x and 'label'not in x for x in a)
# Actual existing guard must reject wrong field/held role before any data body.
cfg=c.policy['stage5'];identity=c.reader.guard_identity()
d=c.reader.check_use('QLIB::RANK','close',purpose='stage6_numeric_validation',**identity,binding={'fields':['stocks.closeadj']},stage5_approval={k:cfg['approval'][k]for k in ['path','sha256']});assert not d.allowed
checks.append({'source_id':'QLIB::RANK','case':'actual_guard_wrong_field','pass':True,'code':d.code})
assert not source_read_attempts
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
result={'status':'PASS_NUMERIC_PARTIAL_RESOURCE_BUDGET_EXCEEDED'if rss>128*1024**2 else 'PASS_FIVE_ARTIFICIAL_ADAPTERS_ONLY','oracle_compared_rows':compared,'checks':checks,'actual_Stage5_decisions':c.decisions,'source_body_read_attempts':source_read_attempts,'real_source_body_reads':0,'real_factor_values':0,'rss_peak_native_bytes_macos':rss,'memory_budget_MiB':128,'within_memory_budget':rss<=128*1024**2,'source_guard_initial_failure_record':'initial TA inReal role rejected UNKNOWN_ROLE all5; replaced with existing explicit C/O/H/L/V or close/open role bindings; no guard override'}
(H/'test_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False)+'\n');print(json.dumps({k:v for k,v in result.items()if k not in ['checks','actual_Stage5_decisions']},ensure_ascii=False))
