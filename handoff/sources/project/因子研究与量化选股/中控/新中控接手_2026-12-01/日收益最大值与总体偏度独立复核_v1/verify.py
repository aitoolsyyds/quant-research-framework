from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import datetime
import sys,json,hashlib,importlib.util,math
import pyarrow as pa,pyarrow.parquet as pq
ROOT=next(p for p in Path(__file__).resolve().parents if (p/'总体规划与验收标准.md').exists());f=ROOT/'因子研究与量化选股';p=f/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_市场66与月窗组件_v8/OSAP_daily_max_skew_components_v1';load=lambda p:json.loads(p.read_text())
def check(pin):
 b=Path(pin['path']).read_bytes();assert len(b)==pin['bytes']and hashlib.sha256(b).hexdigest()==pin['sha256'];return b
ready=load(p/'DELIVERY_READY.json');check(ready['manifest']);files=load(p/'delivery_manifest.json')['files'];files=list(files.values())if isinstance(files,dict)else files
for pin in files:check(pin)
c=load(p/'contract.json')
for pin in c['source_bindings']:check(pin)
entry=f/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(entry));s=importlib.util.spec_from_file_location('root_daily_mom_s5',entry/'reader.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);rd=m.Stage5Reader();assert rd.guard_identity()==c['stage5_identity'];guards=[]
for sid in c['source_scope']:
 d=rd.read_for_use(sid,'ret',purpose='stage6_numeric_validation',**c['stage5_identity'],binding={'fields':['stocks.closeadj','stocks.date']},stage5_approval=c['stage5_approval']);assert d.allowed;guards.append(d.code)
rows=pq.read_table(pa.BufferReader(check(c['packet']))).to_pylist();raw=load(p/'raw_results.json');actual={ (x['source_id'],x['native_security_id']):x for x in raw};checks=[];returns_checked=0
for pid in c['IDs']:
 w=sorted([r for r in rows if r['native_security_id']==pid and '2020-11-30'<=r['session_date'].date().isoformat()<='2020-12-31'],key=lambda r:r['session_date']);assert len(w)==23
 for r in w:
  assert r['source_observation_present'] and r['closeadj'] is not None and math.isfinite(r['closeadj'])and r['closeadj']>0;assert r['field_issue_mask']is not None and not(r['field_issue_mask']&c['quality_mask']);assert r['assumed_available_at']is not None and r['assumed_available_at']<=datetime.fromisoformat(c['score_at']);assert r['published_at']is None and r['available_at']is None and r['parquet_physical_ordinal']is not None
 values=[]
 for a,b in zip(w,w[1:]):
  exact=F.from_float(b['closeadj'])/F.from_float(a['closeadj'])-1;binary=b['closeadj']/a['closeadj']-1
  with localcontext() as ctx:
   ctx.prec=120;target=Decimal(exact.numerator)/Decimal(exact.denominator);assert abs(Decimal.from_float(binary)-target)<=Decimal('1e-12')+Decimal('1e-10')*abs(target)
  values.append(F.from_float(binary));returns_checked+=1
 n=len(values);assert n==22 and n>=15
 mean=sum(values,F(0))/n;second=sum((x*x for x in values),F(0))/n-mean*mean;third=sum((x*x*x for x in values),F(0))/n-3*mean*(sum((x*x for x in values),F(0))/n)+2*mean**3;assert second>0
 with localcontext()as ctx:
  ctx.prec=120;q=Decimal(second.numerator)/Decimal(second.denominator);r=Decimal(third.numerator)/Decimal(third.denominator);skew=r/(q*q.sqrt())
 for sid,target in [('OSAP:2026.10:MaxRet',Decimal.from_float(float(max(values)))),('OSAP:2026.10:ReturnSkew',skew)]:
  a=actual[sid,pid];assert a['status']=='VALID'and a['valid_return_count']==n;error=abs(Decimal.from_float(a['raw'])-target);assert error<=Decimal('1e-12')+Decimal('1e-10')*abs(target);checks.append({'id':sid,'native':pid,'raw':a['raw'],'reference120':str(target),'error':str(error),'n':n})
out={'status':'PASS_6_NATIVE_DAILY_PRICE_INDEX_COMPONENT_CASES','verified_files':len(files),'actual_guard_before_decode':guards,'independent_daily_return_checks':returns_checked,'checks':checks,'independence':'No A kernel or oracle imported. Root uses exact rawmoment Fraction identities, Decimal120 and max to reconstruct registered population-skew profile.','limits':['vendorfixedsnapshot priceindexreturn notcompletewealth/originalCRSPret','populationbiasprofile explicit; originalPolarsdefaultcompatibilitynotcertified','3IDs202012only;actualpublicationunknown;approvedassumedclock','noeffectiveness/allhistory/allparameters'], 'coverage_increment':0};(Path(__file__).parent/'result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'files':len(files),'dailyreturns':returns_checked,'outputs':len(checks),'status':'PASS'},ensure_ascii=False))
