"""Bounded annual arithmetic on saved actual facts; no monthly production/republication."""
from pathlib import Path
from fractions import Fraction as F
from datetime import datetime
import json,importlib.util,sys,hashlib
P=Path(__file__).resolve().parent;ROOT=P.parent.parent;C=ROOT/'因子研究与量化选股/因子定义修正';sys.path.insert(0,str(C))
from che_corrections_v1 import JKP_CASH_AFFECTED
from current import calculate_corrected
S=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';sp=json.loads((S/'D_财报155上下文缺失与合并修复_v31/specs.json').read_text())['records'];source=S/'A_REAL财报162共享输入_v45/run_shared_v3/input_contexts.json';blob=source.read_bytes();contexts=json.loads(blob);c=next(x for x in contexts if x['security_id']=='SHARADAR:199059'and x['dimension']=='ARY')
# Select the saved report for each exact fiscal-year lag, never nearest-row or current restatement.
periods={0:'2019-09-28',12:'2018-09-29',36:'2016-09-24'}
class ActualContext:
 def __init__(self):self.used=[];self.branches=[];self.dimension='ARY'
 def value(self,field,lag=0):return self.read(field,lag)
 def read(self,field,lag=0,role='raw'):
  rows=[r for r in c['facts']if r['reportperiod']==periods[lag]and r['field']==field];assert len(rows)==1,(field,lag,len(rows));r=rows[0]
  assert r['source_quality_state']=='VALID'and r['status']=='valid_native_fact',(field,r['status'])
  assert r['currency']=='USD'and r['unit']=='currency'
  assert datetime.fromisoformat(r['assumed_available_at'])<datetime.fromisoformat('2021-01-04T21:00:00+00:00')
  self.used.append({k:r[k]for k in ['field','value','reportperiod','filing_date','parquet_physical_ordinal','assumed_available_at']})
  return F(r['value'])
def load(name,path):
 spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);sys.modules[name]=m;spec.loader.exec_module(m);return m
sys.path.insert(0,str(S/'D_JKP共享余额算子_v5'));modules={};results=[]
for sid in sorted(JKP_CASH_AFFECTED):
 p=Path(sp[sid]['operator']['path']);key=str(p)
 if key not in modules:modules[key]=load('_cash_audit_operator_'+str(len(modules)),p)
 op=modules[key].calculate;oldc=ActualContext();newc=ActualContext();old=op(sid.split(':',1)[1],oldc,200);new=calculate_corrected(sid,newc,count=200,original_calculate=op)['raw']
 results.append({'source_id':sid,'old':float(old),'corrected':float(new),'changed':new!=old,'used_new':newc.used,'original_operator_sha256':hashlib.sha256(p.read_bytes()).hexdigest(),'scope':'AAPL annual2019 with exact annual lags, not full month-model adoption'})
for name in ['salecash','DelCOA','currat','pchcurrat']:
 ctx=ActualContext();new=calculate_corrected('OSAP:2026.10:'+name,ctx)['raw'];results.append({'source_id':'OSAP:2026.10:'+name,'corrected':float(new),'used_new':ctx.used,'scope':'AAPL annual2019 with exact annual lags, not full month-model adoption'})
for row in results:
 # Every used field in a selected report must have the identical filing/physical row.
 for period in set(r['reportperiod']for r in row['used_new']):
  rr=[r for r in row['used_new']if r['reportperiod']==period];assert len({(r['filing_date'],r['parquet_physical_ordinal'])for r in rr})==1
out={'input_sha256':hashlib.sha256(blob).hexdigest(),'actual_saved_fact_arithmetic_checks':len(results),'production_rows_overwritten':0,'results':results};(P/'现金映射15项_真实财报有界核验.json').write_text(json.dumps(out,ensure_ascii=False,indent=2));print(json.dumps([{k:v for k,v in r.items()if k not in ['used_new','scope','original_operator_sha256']}for r in results],ensure_ascii=False,indent=2))
