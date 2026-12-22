from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import datetime
import json,hashlib,sys,importlib.util,re
import pyarrow as pa,pyarrow.parquet as pq
ROOT=next(p for p in Path(__file__).resolve().parents if (p/'总体规划与验收标准.md').exists())
FR=ROOT/'因子研究与量化选股';N=FR/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';P=N/'A_市场66与月窗组件_v8/long_seasonal_numeric_v1';C=FR/'中控/新中控接手_2026-12-01';load=lambda p:json.loads(p.read_text())
def check(pin):
 b=Path(pin['path']).read_bytes();assert len(b)==pin['bytes'] and hashlib.sha256(b).hexdigest()==pin['sha256'];return b
ready=load(P/'DELIVERY_READY.json');check(ready['manifest']);files=load(P/'delivery_manifest.json')['files'];files=list(files.values()) if isinstance(files,dict) else files
for pin in files:check(pin)
contract=load(P/'contract.json');receipt=load(C/'ALXN5789行长季节性输入中控验收_v1.json');assert receipt['input']==contract['packet']
entry=FR/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(entry));s=importlib.util.spec_from_file_location('root_long_seasonal_numeric_s5',entry/'reader.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);rd=m.Stage5Reader();assert rd.guard_identity()==contract['stage5_identity'];guards=[]
for item in contract['scope_register']:
 sid=item['source_id'];role='monthly_total_return' if sid.startswith('JKP') else 'ret';d=rd.read_for_use(sid,role,purpose='stage6_numeric_validation',**contract['stage5_identity'],binding={'fields':['stocks.closeadj','stocks.date']},stage5_approval=contract['stage5_approval']);assert d.allowed;guards.append(d.code)
rows=pq.read_table(pa.BufferReader(check(contract['packet']))).to_pylist();assert len(rows)==5789;monthlast={}
for row in sorted(rows,key=lambda r:r['session_date']):
 assert row['native_security_id']==197642 and row['source_observation_present'] is True and row['closeadj']>0 and not (row['field_issue_mask']&800)
 assert row['published_at'] is None and row['available_at'] is None and row['assumed_available_at']<=datetime.fromisoformat(contract['score_at'])
 monthlast[str(row['session_date'])[:7]]=row
keys=sorted(monthlast);assert len(keys)==277;values=[None]+[monthlast[b]['closeadj']/monthlast[a]['closeadj']-1 for a,b in zip(keys,keys[1:])];t=len(keys)-1;raw=load(P/'raw_results.json');assert len(raw)==11;checks=[]
for a in raw:
 sid=a['source_id'];name=sid.split(':')[-1]
 if sid.startswith('JKP'):
  lo,hi,part=re.fullmatch(r'seas_(\d+)_(\d+)(an|na)',name).groups();lo,hi=int(lo),int(hi);assert len(keys)>=12*hi
  annual=set(range(12*lo-1,12*hi,12));alllags=set(range(12*(lo-1),12*hi));needed=annual if part=='an' else alllags;used=annual if part=='an' else alllags-annual
 else:
  bounds={'MomOffSeason06YrPlus':(60,120),'MomOffSeason11YrPlus':(120,180),'MomOffSeason16YrPlus':(180,240),'MomSeason11YrPlus':(131,180),'MomSeason16YrPlus':(191,240)}
  lo,hi=bounds[name];used=set(k for k in range(lo,hi) if (k+1)%12!=0) if name.startswith('MomOff') else set(range(lo,hi,12));needed=used
 assert all(t-k>=1 and values[t-k] is not None for k in needed)
 answer=sum((F.from_float(values[t-k]) for k in used),F(0))/len(used)
 assert a['status']=='VALID' and a['native_security_id']==197642 and F(a['Fraction_oracle'])==answer
 with localcontext() as ctx:
  ctx.prec=120;expected=Decimal(answer.numerator)/Decimal(answer.denominator);err=abs(Decimal.from_float(a['raw'])-expected);assert err<=Decimal('1e-12')+Decimal('1e-10')*abs(expected)
 dep=sorted({j for lag in needed for j in [t-lag,t-lag-1]});clocks=[monthlast[keys[j]]['assumed_available_at'] for j in dep];assert max(clocks)<=datetime.fromisoformat(contract['score_at'])
 checks.append({'source_id':sid,'input_project_version':a['input_project_version'],'exact_rational':str(answer),'raw':a['raw'],'abs_error120':str(err),'fixed_denominator':len(used),'needed_return_months':[keys[t-k] for k in sorted(needed)],'price_dependency_months':[keys[j] for j in dep],'price_dependency_ordinals':[monthlast[keys[j]]['parquet_physical_ordinal'] for j in dep],'max_actual_used_assumed_clock':max(clocks).isoformat()})
result={'status':'PASS_11_LONG_SEASONAL_PRICE_INDEX_PROJECT_CASES','frozen_files':len(files),'input_acceptance':str(C/'ALXN5789行长季节性输入中控验收_v1.json'),'actual_guards_before_decode':len(guards),'quote_cache_decodes':1,'quote_bytes':contract['packet']['bytes'],'monthend_count':len(keys),'checks':checks,'independence':'Root derived lags from exactnames and Fraction sum of monthly binary64 returns; no A/B numericalkernel imported. B separatecheck pending.','limits':['OnefixedALXN202012case perdefinition;notauthorRI/wealth/strictPIT/effects','Allneededmonth returns valid here; earliermissingbranchcasesremainunchanged'],'coverage_increment':0}
(Path(__file__).parent/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','outputs':len(checks),'months':277,'quote_bytes':contract['packet']['bytes'],'files':len(files)},ensure_ascii=False))
