from pathlib import Path
import json,sys,copy,csv,gzip,datetime as dt,importlib.util
from unittest.mock import patch
import pandas as pd,pyarrow.ipc as ipc,pyarrow.parquet as pq
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;D=H.parent/'D_收入研发共享输入_v22';B=H.parents[2];M=B/'研究数据/Sharadar研究适用性审查_2026-12-01/derived'
sys.path.insert(0,str(D));import signed_input_gate as gate
c=json.loads((D/'input_contract.json').read_text());events=[];checks=[];oldread=Path.read_bytes
def trip(p,*a,**kw):
 if p.suffix=='.parquet':events.append(str(p));raise AssertionError('PAYLOAD_GATE_TRIP')
 return oldread(p,*a,**kw)
with patch.object(Path,'read_bytes',trip),patch.object(pq,'read_table',lambda *a,**kw:(_ for _ in ()).throw(AssertionError('DECODE_GATE_TRIP'))):
 g=gate.require(c);checks.append('actual8_original_roles_allow')
 for key,value in [('purpose','effects'),('numeric_fields',['revenue','revenueusd']),('decision_at','2021-01-03T21:00:00+00:00'),('dimensions',['ARQ'])]:
  x=copy.deepcopy(c);x[key]=value
  try:gate.require(x)
  except AssertionError:checks.append('deny_'+key)
  else:raise AssertionError(key)
assert not events
import active_input as active
raw=ipc.open_file(H/'checkpoints/facts/000.arrow').read_all().to_pylist();qq={r['parquet_physical_ordinal']:r for r in ipc.open_file(H/'checkpoints/quality/000.arrow').read_all().to_pylist()}
with(M/'security_master_native.csv').open()as f:masters=pd.DataFrame([{k:r[k]for k in ['ticker','security_id','currency']}for r in csv.DictReader(f)])
base=next(r for r in raw if r['resolved_security_id']is not None and masters.ticker.eq(r['ticker']).sum()==1 and r['date']is not None and r['reportperiod']is not None and(r['date']-r['reportperiod']).days>=2 and r['revenue']is not None)
base=dict(base,identity_resolution='DIRECT_UNIQUE_NATIVE_TICKER');oid=base['parquet_physical_ordinal'];older=dict(base,date=base['date']-dt.timedelta(days=1),parquet_physical_ordinal=3240441)
oldq=dict(qq[oid]);bad=dict(qq[oid]);bad['revenue']=4;quality={oid:bad,3240441:oldq}
with gzip.open(B/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz','rt')as f:sessions=pd.DataFrame(list(csv.DictReader(f))).rename(columns={'close':'close_at'})
clock='2021-01-04T21:00:00+00:00';cards={r['source_field']:r for r in g['units']};empty=pd.DataFrame(columns=['permaticker','filing_date'])
out=active.available_history(pd.DataFrame([older,base]),quality,masters,sessions,clock,empty,cards,['revenue']);assert len(out['selected'])==1 and out['selected'][0]['status']=='rejected_field_quality_4'and out['selected'][0]['value']is None and out['selected'][0]['source_ref']['parquet_physical_ordinal']==oid
checks.append('two_vintage_latest_bad_no_oldgood_fallback')
notice=pd.DataFrame([dict(permaticker=base['resolved_security_id'].split(':')[-1],filing_date=str(base['date']+dt.timedelta(days=1)))])
out=active.available_history(pd.DataFrame([base]),{oid:qq[oid]},masters,sessions,clock,notice,cards,['revenue','revenueusd','rnd'])
assert all(r['value']is None for r in out['selected'])and any(r['status']=='dependent_nonreliance_scope_review'for r in out['selected']);checks.append('known_statement_nonreliance_holds_no_asset_overlay_clearance')
(H/'remaining_boundaries.json').write_text(json.dumps(dict(status='PASS_INPUT_BOUNDARIES_NOT_REAL_NEW_OBSERVATIONS',checks=checks,count=len(checks),payload_opens=0,gate_payload_attempts=0,source_values_changed=False,fixtures='older row ordinal/date and latest QA perturbed locally; nonreliance notice artificial, not evidence of actualSEC filing. No formula.'),indent=2)+'\n')
print('PASS_BOUNDARIES',len(checks),'Dpayload0')
