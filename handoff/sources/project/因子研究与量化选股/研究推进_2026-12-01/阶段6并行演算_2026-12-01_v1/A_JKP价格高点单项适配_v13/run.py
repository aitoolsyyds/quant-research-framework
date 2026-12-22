import sys,os
sys.dont_write_bytecode=True
os.environ['POLARS_MAX_THREADS']='2'
from pathlib import Path
import json,copy,hashlib,ast,time,resource
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import datetime,timezone
from signed_gate import SignedGate,GateError
H=Path(__file__).resolve().parent

def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False,default=str)+'\n')
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def main():
 c=json.loads((H/'contract.json').read_text());ready=json.loads((H/'READY.json').read_text())
 for b in ready['core_files']+c['input_pins']:assert Path(b['path']).stat().st_size==b['bytes']and sha(b['path'])==b['sha256']
 assert not(H/'started.json').exists();t0=time.monotonic();log=(H/'run.log').open('x',buffering=1)
 def say(x):s=json.dumps(x,default=str);print(s,flush=True);log.write(s+'\n')
 put('started.json',{'PID':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')],'READY_sha256':sha(H/'READY.json')});say({'stage':'START','PID':os.getpid()});gate=SignedGate();request=c['request'];rsha=c['receipt']['sha256'];neg=[]
 changes=[('field_closeadj','field','stocks.closeadj'),('field_unadjusted','field','stocks.closeunadj'),('field_high','field','stocks.high'),('other_ID','source_id','JKP153:prc'),('role','role','raw_ret'),('unit','unit','USD_millions'),('clock','score_at','2020-12-31T21:00:00+00:00'),('secondfactor','apply_adjfct',True),('factor_wrong_type','apply_adjfct',0),('effects','purpose','stage8_effects'),('version','project_version','source_only'),('source_version','source_version','bad'),('quality_mask','quality_mask',832),('namespace','native_ids',[197642]),('window','window',['2020-02','2020-12']),('snapshot','packet_sha256','bad'),('basis','input_basis','nominalclose_times_splitvolume')]
 for label,key,val in changes:
  bad=copy.deepcopy(request);bad[key]=val
  try:gate.read(bad,rsha)
  except GateError as e:neg.append({'case':label,'rejected':True,'code':str(e),'payload_reads':gate.payload_reads});assert gate.payload_reads==0
  else:raise AssertionError('bad request accepted '+label)
 bad=copy.deepcopy(request);bad['input']['sha256']='bad'
 for label,req,pin in [('inputhash',bad,rsha),('receipt_hash',request,'bad')]:
  try:gate.read(req,pin)
  except GateError as e:neg.append({'case':label,'rejected':True,'code':str(e),'payload_reads':gate.payload_reads});assert gate.payload_reads==0
  else:raise AssertionError('bad request accepted '+label)
 put('negative_gate_tests.json',neg);say({'stage':'NEGATIVES_COMPLETE','cases':len(neg),'payload_reads':gate.payload_reads})
 lineage,evidence=gate.read(request,rsha);assert gate.payload_reads==1;put('actual_runtime_guard.json',evidence);say({'stage':'LINEAGE_ACCEPTED','bytes':request['input']['bytes'],'hash_verified_before_JSON_decode':True})
 # The oracle executes the actual frozen aggregation; no whole-source import.
 sys.path.insert(0,c['allowed_fixture_only_polars_runtime']);import polars as pl
 env={'pl':pl,'col':pl.col,'CONSTANT_MAX_ZERO_FRAC':.9};tree=ast.parse(Path(c['source']['path']).read_text())
 for n in tree.body:
  if isinstance(n,ast.FunctionDef)and n.name in ['_guard_constant','prc_to_high']:exec(compile(ast.Module([n],type_ignores=[]),c['source']['path'],'exec'),env)
 results=[];deps=[];score=datetime.fromisoformat(request['score_at'])
 for pid in request['native_ids']:
  s=next(x for x in lineage['securities']if x['native_security_id']==pid);prices={str(r['session_date'])[:10]:r for r in s['price_dependencies']};base=sorted([r for r in s['selected_base']if'2020-01'<=r['date'][:7]<='2020-12'],key=lambda r:r['date']);usable=[];details=[];bad=[]
  for r in base:
   d=prices[r['date']];v=d['close'];reason=None
   if not d['source_observation_present']:reason='SOURCE_ROW_NOT_PRESENT'
   elif d['field_issue_mask']is None or int(d['field_issue_mask'])&776:reason='PRICE_MASK_INVALID'
   elif d['assumed_available_at']is None or datetime.fromisoformat(d['assumed_available_at'])>score:reason='ASSUMED_TIME_INVALID'
   elif d['published_at']is not None or d['available_at']is not None:reason='UNEXPECTED_ACTUAL_TIME_CLAIM'
   if reason:bad.append({'date':r['date'],'reason':reason});continue
   if v is not None:
    if not isinstance(v,(int,float))or not __import__('math').isfinite(v)or v<=0:bad.append({'date':r['date'],'reason':'NONFINITE_OR_NONPOSITIVE_PRICE'});continue
    assert v==r['price_splitadj'];usable.append((r['date'],v))
   details.append({'date':r['date'],'splitclose':v,'source_ordinal':d['parquet_physical_ordinal'],'ret_exc':r['ret_exc'],'FF3_source_line':r['FF3_source_line'],'RF_source_line':r['RF_source_line'],'RF_source_month':r['RF_original_month'],'field_issue_mask':d['field_issue_mask'],'assumed_available_at':d['assumed_available_at'],'published_at':None,'available_at':None})
  nret=sum(r['ret_exc']is not None for r in base);nprice=len(usable);raw=answer=source_value=None;status='VALID'
  if bad:status='HOLD_LOCAL_PRICE_OR_TIME_QUALITY'
  elif nret<120:status='INSUFFICIENT_RET_EXC_MIN120'
  elif nprice<120:status='INSUFFICIENT_PRICE_MIN120'
  elif min(v for day,v in usable)==max(v for day,v in usable):status='SOURCE_CONSTANT_PRICE_NULL'
  else:
   raw=usable[-1][1]/max(v for day,v in usable);answer=F(usable[-1][1])/max(F(v)for day,v in usable)
   with localcontext()as ctx:ctx.prec=120;dr=Decimal(answer.numerator)/Decimal(answer.denominator);assert abs(Decimal(raw)-dr)<=Decimal('1e-12')+Decimal('1e-10')*abs(dr)
  data={'id_int':[pid]*nprice,'group_number':[0]*nprice,'date':[day for day,v in usable],'prc_adj':[v for day,v in usable]};df=pl.DataFrame(data).lazy()
  if nret>=120 and not bad:
   q=env['prc_to_high'](df,'_252d',120).collect().to_dicts();source_value=q[0]['prc_highprc_252d']if q else None
  assert (raw is None)==(source_value is None)
  if raw is not None:assert abs(raw-source_value)<=1e-12+1e-10*abs(raw)
  rec={'source_id':request['source_id'],'source_version':request['source_version'],'project_version':request['project_version'],'input_basis':request['input_basis'],'native_security_id':pid,'status':status,'raw':raw,'independent_Fraction_ratio':str(answer)if answer is not None else None,'fixed_source_Polars':source_value,'ret_exc_count':nret,'price_count':nprice,'last_price_date':usable[-1][0]if usable else None,'last_price':usable[-1][1]if usable else None,'maximum_close':max((v for day,v in usable),default=None),'max_dependency_assumed_available':max((r['assumed_available_at']for r in details),default=None),'published_at':None,'available_at':None,'score_at':request['score_at'],'lineage_sha256':request['input']['sha256'],'signed_delta_sha256':rsha,'direction':None,'score':None,'future_label':None};results.append(rec);deps.append({'native_security_id':pid,'price_rows':details,'local_hold_reasons':bad});say({'stage':'CASE_COMPLETE',**rec})
 put('raw_results.json',results);put('actual_dependencies.json',deps)
 for b in c['input_pins']:assert sha(b['path'])==b['sha256']
 u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3
 result={'actual_exit':0,'PID':os.getpid(),'cases':len(results),'finite':sum(r['raw']is not None for r in results),'status_counts':{s:sum(r['status']==s for r in results)for s in sorted({r['status']for r in results})},'negative_calls_rejected_before_payload':len(neg),'lineage_payload_reads':gate.payload_reads,'lineage_bytes':request['input']['bytes'],'quote_cache_decodes':0,'original_source_reads':0,'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-t0,'polars':pl.__version__,'controller_numeric_signoff':None};put('run_result.json',result);say({'stage':'COMPLETE',**result});log.close()
if __name__=='__main__':main()
