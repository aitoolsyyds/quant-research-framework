"""REAL6 end-to-end exactkeys/clocks and independent rational SMA answer."""
from pathlib import Path
from fractions import Fraction
from decimal import Decimal,localcontext
from dataclasses import asdict
from unittest.mock import patch
import io,builtins,hashlib,json,math,time,os,resource
import sys
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v8_1')
from api import H,Registry,calculate_batch
from prepared_real import C
ROOT_QA=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/首批真实多时期SMA输入中控独立核验_v1/real_v8_1');RUN=ROOT_QA/"runs";F=ROOT_QA/"fixtures";F.mkdir(parents=True,exist_ok=True)
r=Registry();call=r.call('TALIB::SMA',source_version=C['source_version'],project_version=C['project_version'],input_basis=C['input_basis'],parameters=C['source_parameters']);execution=dict(artifact_root=str(RUN),resume=False,real_authorization=C['authority']);scope=C['scope'];packet=Path(C['packet']['path']).resolve();matrix=Path(H.parent/'B_阶段6统一调用_v2/C81_input/input.npz').resolve();opens=[];original_io=io.open;original_builtin=builtins.open

def watched(fn):
 def op(file,*args,**kwargs):
  if isinstance(file,(str,bytes,Path)):
   p=Path(file).resolve()
   if p==matrix or 'C_全命名空间2020共享行情缓存_v1/parts/'in str(p):raise RuntimeError('FORBIDDEN_ORIGINAL_OR64_CACHE_READ')
   if p==packet:opens.append(str(p))
  return fn(file,*args,**kwargs)
 return op
start=time.monotonic()
with patch.object(io,'open',watched(original_io)),patch.object(builtins,'open',watched(original_builtin)):
 actual,receipts=calculate_batch([call],scope=scope,input_manifest=C['input_manifest'],execution=execution,registry=r)
assert len(opens)==1 and len(actual)==6
receipt=receipts[0];assert receipt['origin']=='REAL'and receipt['finite_rows']==4 and receipt['held_rows']==2 and receipt['packet_io']['packet_source_open_calls']==1
# Independently read accepted REAL packet, using approved input-QA gate, same-buffer reader.
from prepared_real import metadata_preflight
_,_,_,_,_,_,buffer=metadata_preflight([call],scope,C['input_manifest'],execution,r)
policy_binding=json.loads(Path(C['input_policy']['path']).with_name('real_input_policy_binding.json').read_text());table,qr=buffer.read_input(C['input_manifest'],policy_binding=policy_binding)
source=table.to_pylist();lookup={(x['native_class_id'],x['date'].isoformat()):x for x in source};expected={};checks=[]
for s in scope['signals']:
 days=sorted({x['date'].isoformat()for x in source if x['date'].isoformat()<=s['observation_cutoff']})[-30:];assert len(days)==30
 for pid in scope['native_ids']:
  rows=[lookup[pid,d]for d in days];valid=[x for x in rows if x['source_parquet_physical_ordinal']is not None and x['unit_ready']and not(x['field_issue_mask']&776)and math.isfinite(x['close'])and x['close']>0];q=sum((Fraction.from_float(x['close'])for x in rows),Fraction(0))/30 if len(valid)==30 else None
  key=('TALIB::SMA','SHARADAR:'+str(pid),s['period_id'],'outReal');expected[key]=dict(value=q,signal=s['signal_at'],available=max(x['assumed_available_at']for x in rows),valid=len(valid),dates=days)
keys=[(x.source_id,x.security_id,x.period_id,x.component_id)for x in actual];assert len(set(keys))==6 and set(keys)==set(expected)
for x in actual:
 e=expected[x.source_id,x.security_id,x.period_id,x.component_id]
 assert x.period_convention=='YYYYMMDD'and x.signal_available_at==e['signal']and x.input_manifest_hash==C['input_manifest']['sha256']
 from datetime import datetime
 assert datetime.fromisoformat(x.latest_input_available_at)==e['available']
 if e['value']is None:assert x.raw_value is None and x.value_status=='HELD_REQUIRED_CALENDAR_GAP'and('VALID_REQUIRED_BARS_'+str(e['valid'])+'_OF_30')in x.reason_codes
 else:
  assert x.raw_value is not None and x.value_status=='VALID'
  with localcontext()as ctx:
   ctx.prec=100;exact=Decimal(e['value'].numerator)/Decimal(e['value'].denominator);error=abs(Decimal.from_float(x.raw_value)-exact);rounding_bound=Decimal.from_float(math.ulp(x.raw_value))*2;assert error<=rounding_bound,(x.security_id,x.period_id,str(error),str(rounding_bound))
 checks.append(dict(source_id=x.source_id,security_id=x.security_id,period_id=x.period_id,origin='REAL',status=x.value_status,valid_daily_bars=e['valid'],min_bars=30,raw_value=x.raw_value,oracle_exact_fraction=str(e['value'])if e['value']is not None else None,signal=x.signal_available_at,input_manifest_hash=x.input_manifest_hash,independent_fraction_pass=True))
# Same-bound completed resume reads committed parts; packet must not reopen.
before={p.name:hashlib.sha256(p.read_bytes()).hexdigest()for p in(RUN).glob('part_*.json')};opens.clear()
with patch.object(io,'open',watched(original_io)),patch.object(builtins,'open',watched(original_builtin)):
 resumed,rr=calculate_batch([call],scope=scope,input_manifest=C['input_manifest'],execution={**execution,'resume':True},registry=r)
assert not opens and all(x['resumed']for x in rr[0]['commits'])and rr[0]['packet_io']['packet_file_returned_bytes']==0
assert before=={p.name:hashlib.sha256(p.read_bytes()).hexdigest()for p in(RUN).glob('part_*.json')};assert[asdict(x)for x in resumed]==[asdict(x)for x in actual]
for name,value in [('rows',[asdict(x)for x in actual]),('first_execution_receipt',receipt),('completed_resume_receipt',rr[0]),('numeric_checks',checks)]:
 (F/(name+'.json')).write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
result=dict(status='PASS_REAL_SMA30_EXACT6_EXECUTOR_PENDING_CONTROLLER',origin='REAL',source_ids=1,output_rows=6,finite=4,held_gap=2,exact_expected_keyset_equal=True,first_call_packet_opens=1,completed_resume_packet_opens=0,original_matrix_or64_cachepart_reads=0,independent_oracle='exact Fraction(binary64 source close) sum/30, compare stable fsum/n within2ulp, no producer kernel imported by answer',seconds=time.monotonic()-start,PID=os.getpid(),peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if __import__('sys').platform=='darwin'else 1024),coverage_increment=0,full518_generic_engine=False)
(F/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('PASS_REAL_SMA6',result['finite'],result['held_gap'])
