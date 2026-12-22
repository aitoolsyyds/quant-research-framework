from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import date,timedelta,datetime
import json,hashlib,math
P=Path(__file__).resolve().parent;C=P.parents[2]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_B新版统一调用独立验收_v1/artificial_runtime_v1'
rows=json.loads((C/'actual_rows.json').read_text());sc=json.loads((C/'scope.json').read_text());calls=json.loads((C/'calls.json').read_text());by={x['source_id']:x for x in calls};days=[];d=date(2018,1,2)
while len(days)<80:
 if d.weekday()<5:days.append(str(d))
 d+=timedelta(days=1)
keys=[];worst=0
for r in rows:
 call=by[r['source_id']];s=next(x for x in sc['signal_schedule']if x['period_id']==r['period_id']);sid=r['security_id'];j=sc['security_ids'].index(sid);i=days.index(s['observation_cutoff']);vals=[F(100+100*j+k)for k in range(i+1)];name=r['source_id'].split('::')[1];params=call['parameters'];n=int(params['optInTimePeriod'])
 if name=='SMA':expected=sum(vals[-n:])/n
 elif name=='EMA':
  expected=sum(vals[:n])/n
  for x in vals[n:]:expected+=(x-expected)*F(2,n+1)
 elif name=='WMA':expected=sum(F(k+1)*x for k,x in enumerate(vals[-n:]))/sum(range(1,n+1))
 else:
  assert name=='BBANDS';v=vals[-n:];mean=sum(v)/n;var=sum((x-mean)**2 for x in v)/n
  with localcontext()as ctx:
   ctx.prec=80;mean=Decimal(mean.numerator)/Decimal(mean.denominator);sd=(Decimal(var.numerator)/Decimal(var.denominator)).sqrt();comp=r['component_id'];assert comp in ['outRealUpperBand','outRealMiddleBand','outRealLowerBand'];expected=mean+({'outRealUpperBand':Decimal(2),'outRealMiddleBand':Decimal(0),'outRealLowerBand':Decimal(-2)}[comp])*sd
 actual=r['raw_value'];assert math.isfinite(actual);error=abs(actual-float(expected));worst=max(worst,error);assert error<=1e-10+1e-12*abs(float(expected))
 assert r['signal_available_at']==s['signal_at'] and datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(s['signal_at']);assert r['availability_basis']=='ARTIFICIAL_ONLY_NEXT_LOGICAL_SESSION_CLOSE' and r['kernel_version']=='ARTIFICIAL_TECHNICAL_BARS_V2' and r['original_definition_version']==call['source_version'] and r['value_status']=='VALID'
 keys.append((r['source_id'],sid,r['period_id'],r['component_id']))
assert len(rows)==len(set(keys))==24
receipts=json.loads((C/'worker_receipts.json').read_text());resume=json.loads((C/'resume_receipts.json').read_text());assert len(receipts)==len(resume)==3
for a,b in zip(receipts,resume):
 assert a['run_id']==b['run_id'] and a['rows']==b['rows'] and a['packet_opens']==1
 for q in a['commits']:
  x=q['part'];raw=Path(x['path']).read_bytes();assert len(raw)==x['bytes'] and hashlib.sha256(raw).hexdigest()==x['sha256']
 assert all(q['resumed'] for q in b['commits'])
result={'status':'PASS_ROOT_SCOPED24_ARTIFICIAL_OUTPUT_VALUES_KEYS_CLOCKS_AND_COMMITPINS','source_ids':sorted(by),'rows':24,'groups':3,'security_ids':2,'periods':2,'maximum_abs_error':worst,'EMA_oracle':'exactFractionfullseedthenrecurrence, notshortcutaffineformula','BBANDS_oracle':'80digitDecimalpopulationstdev','real_source_reads':0,'original_C_test_replayed':False,'scope_limit':'4fixedparametertechnicalprofilesonly; notall208candidatesorrealuniversalAPI; resourcepeaksperprocess, treeaggregateunmeasured','C_freeze_review':'PENDING_FINAL_READY'}
(P/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))
