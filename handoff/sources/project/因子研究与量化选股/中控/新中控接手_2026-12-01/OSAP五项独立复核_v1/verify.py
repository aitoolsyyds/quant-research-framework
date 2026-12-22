"""Root independent finite-case QA. No D calculator/operator/oracle imports."""
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import date,datetime,timezone
import json,hashlib,bisect,csv,gzip
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;AREA=P.parents[2];D=AREA/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_OSAP流动折旧算子_v8'
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def checked(r):
 p=Path(r['path']);assert sha(p)==r['sha256'];assert 'bytes'not in r or p.stat().st_size==r['bytes'];return p
def month(d):return d.year*12+d.month-1
def main():
 c=json.loads((D/'batch_contract.json').read_text());bindings=json.loads((D/'runtime_bindings.json').read_text())['files']
 for r in bindings:checked(r)
 for r in [*c['helpers'],c['causal_fill_reuse'],c['operator'],c['panel'],c['quality_acceptance']]:checked(r)
 for r in c['sources']:checked(r['source_file'])
 rows=pq.read_table(checked(c['input_cache'])).to_pylist();byid={r['parquet_physical_ordinal']:r for r in rows};qs={r['parquet_physical_ordinal']:r for r in pq.read_table(checked(c['quality_cache'])).to_pylist()}
 path=AREA/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
 with gzip.open(path,'rt')as f:calendar=list(csv.DictReader(f))
 days=[r['session_date']for r in calendar];closes=[datetime.fromisoformat(r['close'])for r in calendar]
 def after(d):return closes[bisect.bisect_right(days,str(d))]
 def model(d):y,m=divmod(month(d)+6,12);return after(date(y,m+1,1))
 out={(r['source_id'],r['security_id']):r for r in json.loads((D/'raw_values.json').read_text())};ev=json.loads((D/'calculation_evidence.json').read_text());assert len(out)==len(ev)==15;checks=[];cellcount=0;decision=datetime.fromisoformat(c['decision_at'])
 for e in ev:
  values={};times=[]
  for x in e['input_cells']:
   rr=x['source_ref'];row=byid[rr['parquet_physical_ordinal']];f=x['field'];t=x['requested_month'];lag=x['requested_calendar_lag'];assert row['dimension']=='ARY'and row['fiscalperiod'].endswith('-FY');assert x['security_id']==e['security_id']and rr['ticker']==row['ticker'];assert str(row['date'])==x['filing_date']and str(row['reportperiod'])==x['reportperiod'];assert row['date']>=row['reportperiod'];assert qs[row['parquet_physical_ordinal']][f]==x['quality_enum']==0 and qs[row['parquet_physical_ordinal']]['domain__'+f]==x['domain_bits']==0
   assert x['native_status']=='valid_native_fact'and x['native_unit']=='currency';assert month(date(2020,12,1))-t==lag;assert month(row['reportperiod'])+6<=t<month(row['reportperiod'])+18
   # Select as-of latest filing per report, then latest report active at exact requested month.
   candidates=[r for r in rows if r['ticker']==row['ticker']and r['dimension']=='ARY'and month(r['reportperiod'])+6<=t<month(r['reportperiod'])+18 and after(r['date'])<=decision]
   latest_report=max(r['reportperiod']for r in candidates);candidates=[r for r in candidates if r['reportperiod']==latest_report];latest_date=max(r['date']for r in candidates);candidates=[r for r in candidates if r['date']==latest_date];assert len(candidates)==1 and candidates[0]['parquet_physical_ordinal']==row['parquet_physical_ordinal']
   native,anchor=after(row['date']),model(row['reportperiod']);assert native==datetime.fromisoformat(x['native_assumed_available_at'])and anchor==datetime.fromisoformat(x['model_anchor_next_session_close']);times.extend([native,anchor]);key=f,lag;v=F(row[f]);assert key not in values or values[key]==v;values[key]=v;cellcount+=1
  def value(f,l=0):return values[f,l]
  name=e['name']
  if name=='depr':expected=value('depamor')/value('ppnenet')
  elif name=='pchdepr':expected=(value('depamor')/value('ppnenet'))/(value('depamor',12)/value('ppnenet',12))-1
  elif name=='currat':expected=value('assetsc')/value('liabilitiesc')
  elif name=='pchcurrat':expected=(value('assetsc')/value('liabilitiesc'))/(value('assetsc',12)/value('liabilitiesc',12))-1
  elif name=='pchquick':expected=((value('assetsc')-value('inventory'))/value('liabilitiesc'))/((value('assetsc',12)-value('inventory',12))/value('liabilitiesc',12))-1
  else:raise ValueError(name)
  actual=out[e['source_id'],e['security_id']];assert str(expected)==e['exact_rational'];assert actual['value_status']=='VALID_PROJECT_FINITE_BRANCH';assert datetime.fromisoformat(actual['latest_input_available_at'])==max(times)==datetime.fromisoformat(e['effective_available_at'])<=decision;assert actual['signal_available_at']==c['decision_at']and actual['input_manifest_hash']==c['input_cache']['sha256']
  with localcontext()as ctx:
   ctx.prec=90;want=Decimal(expected.numerator)/Decimal(expected.denominator);assert abs(want-Decimal(actual['raw_value']))<=max(abs(want),1)*Decimal('1e-58')
  checks.append({'source_id':e['source_id'],'security_id':e['security_id'],'exact_rational':str(expected),'effective_available_at':max(times).isoformat(),'match':True})
 execution=json.loads((D/'execution.json').read_text());assert len(execution)==2 and all(x['exit']==0 for x in execution)
 result={'at_utc':datetime.now(timezone.utc).isoformat(),'status':'ROOT_15_FINITE_CASES_MATCH_CACHE_FORMULA_CLOCK','checks':checks,'input_field_cells':cellcount,'cases':15,'cache_rows':len(rows),'runtime_bound_files':len(bindings),'native_source_files':5,'no_D_math_imports':True,'no_original_fact_or_quality_reads':True,'limits':['finite cases only;0.001amount branch not accepted','native snapshotcurrency anddepamor composition not authorCRSPCompustat equivalence','declared+6anchor/calendarcarry accepted locally; not exact actualpublication']};(P/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('root15 manual exactFraction plus',cellcount,'field/quality/clock/latest-report-selection checks pass')
if __name__=='__main__':main()
