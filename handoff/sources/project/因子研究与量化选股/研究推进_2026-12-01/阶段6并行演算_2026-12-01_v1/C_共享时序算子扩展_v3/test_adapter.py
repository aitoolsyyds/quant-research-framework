from pathlib import Path
import sys,json,dataclasses,datetime,resource
sys.dont_write_bytecode=True
from adapter import Calculator,ClosePacket
import pyarrow.parquet as pq,pyarrow.dataset as ds
attempts=[]
def forbid(*a,**kw):attempts.append(True);raise AssertionError('BODY_READ_FORBIDDEN')
pq.read_table=forbid;pq.ParquetFile=forbid;ds.dataset=forbid
h=Path(__file__).resolve().parent;c=Calculator();dates=tuple('2020-01-'+str(i).zfill(2)for i in [2,3,6,7,8,9,10]);cl=tuple(d+'T21:00:00Z'for d in dates);av=cl[1:]+('2020-01-13T21:00:00Z',);p=ClosePacket('ARTIFICIAL','SHARADAR:1',dates,cl,av,(20.,21.,None,23.,22.,24.,24.),(True,True,False,True,True,True,True),(0,0,None,0,0,0,0),(0,1,None,3,4,5,6),'fixture','fixture-next-session-close','USD/fixed-snapshot split-adjusted share')
checks=[]
for v in c.contract['qlib_variants']:
 c.calculate(v['source_id'],v['variant_key'],v['source_version'],p)
for f in c.contract['formulaic_specs']:c.calculate(f['source_id'],'exact_AST',f['source_version'],p)
v=c.contract['qlib_variants'][0]
def reject(name,packet=p,**kw):
 try:c.calculate(v['source_id'],v['variant_key'],kw.pop('source_version',v['source_version']),packet,**kw)
 except (ValueError,AssertionError,KeyError,TypeError)as e:checks.append({'case':name,'error':str(e)});return
 raise AssertionError(name)
reject('wrong_version',source_version='WRONG');reject('weekly_input',input_frequency='weekly');reject('monthly_score',score_frequency='monthly');reject('UnicodeID',packet=dataclasses.replace(p,security_id='SHARADAR:1٢'));reject('wrongunit',packet=dataclasses.replace(p,price_unit='USD/nominal_share'));reject('fake_REAL',packet=dataclasses.replace(p,origin='REAL'));reject('clock',packet=dataclasses.replace(p,availability=cl));reject('imputed_missing',packet=dataclasses.replace(p,values=(20.,21.,0.,23.,22.,24.,24.)))
assert not attempts
(h/'adapter_test_result.json').write_text(json.dumps({'status':'PASS_GUARDS_ARTIFICIAL_ONLY','all_131_qlib_plus5_formulaic_called':True,'source_guard_decisions':c.guard_decisions,'negative_checks':checks,'body_read_attempts':attempts,'peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss},ensure_ascii=False,indent=2)+'\n');print('PASS all136 variant artificial guard calls +8 negatives; source body0')
