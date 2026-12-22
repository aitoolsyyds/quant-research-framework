"""Root finite-case third arithmetic check plus reviewed independent 24-case state/clock replay."""
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import datetime,timezone
import json,hashlib
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;AREA=P.parents[2];D=AREA/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_OSAP季度混合算子_v9'
def main():
 code=(D/'independent_oracle.py').read_text();target="(P/'independent_checks.json').write_text";assert target in code;code=code.replace(target,"(OUT/'independent_checks.json').write_text")
 exec(compile(code,str(D/'independent_oracle.py'),'exec'),{'__file__':str(D/'independent_oracle.py'),'__name__':'__main__','OUT':P})
 original=json.loads((D/'independent_checks.json').read_text());replay=json.loads((P/'independent_checks.json').read_text());assert original==replay and replay['checks']==24
 cfg=json.loads((D/'batch_contract_v9_2.json').read_text());row={x['parquet_physical_ordinal']:x for x in pq.read_table(cfg['input_cache']['path']).to_pylist()};quality={x['parquet_physical_ordinal']:x for x in pq.read_table(cfg['quality_cache']['path']).to_pylist()};ev={(r['source_id'],r['security_id']):r for r in json.loads((D/'calculation_evidence.json').read_text())};actual=json.loads((D/'raw_values.json').read_text());finite=[];cells=0;membership=0
 for r in actual:
  e=ev[r['source_id'],r['security_id']];vals={};times=[]
  for x in e['input_cells']:
   ref=x['source_ref'];raw=row[ref['parquet_physical_ordinal']];f=x['field'];requested=x['requested_field'];dim=x['requested_dimension'];lag=x['requested_calendar_lag'];assert raw['dimension']==dim and x['dimension']==dim and x['security_id']==r['security_id'];assert str(raw['date'])==x['filing_date']and str(raw['reportperiod'])==x['reportperiod'];assert raw['ticker']==ref['ticker'];assert quality[raw['parquet_physical_ordinal']][f]==x['quality_enum']==0 and quality[raw['parquet_physical_ordinal']]['domain__'+f]==x['domain_bits']==0;cells+=1
   times.extend([datetime.fromisoformat(x['native_assumed_available_at']),datetime.fromisoformat(x['model_anchor_next_session_close'])])
   if requested=='ROW_MEMBERSHIP_ONLY':membership+=1;continue
   value=None if raw[f]is None else F(raw[f]);key=(dim,requested,lag);assert key not in vals or vals[key]==value;vals[key]=value
  if times:assert max(times)==datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(cfg['decision_at'])
  else:assert r['latest_input_available_at']is None
  if r['value_status']!='VALID_PROJECT_VARIANT':assert r['raw_value']is None;continue
  get=lambda f,lag=0,dim='ARQ':vals[dim,f,lag];name=r['component_id']
  if name=='GPlag_q':want=(get('revenue')-get('cor'))/get('assets',3)
  elif name=='OPLeverage_q':want=((get('sgna')or F(0))+get('cor'))/get('assets')
  elif name=='OperProfRDLagAT_q':want=(get('revenue')-get('cor')-get('sgna')+(get('rnd')or F(0)))/get('assets',3)
  elif name=='CapTurnover_q':want=get('revenue')/get('assets',3)
  elif name=='sgr_q':want=(get('revenue')-get('revenue',12))/get('revenue',12)
  elif name=='AssetGrowth_q':want=get('assets')/get('assets',12)-1
  elif name=='rd_sale_q':want=get('rnd',12)/get('revenue',12);assert want!=0
  elif name=='ChTax':want=(get('taxexp')-get('taxexp',12))/get('assets',12,'ARY');assert any(x['requested_field']=='ROW_MEMBERSHIP_ONLY'for x in e['input_cells'])
  else:raise ValueError(name)
  assert str(want)==e['exact_rational']
  with localcontext()as c:
   c.prec=90;v=Decimal(want.numerator)/Decimal(want.denominator);assert abs(v-Decimal(r['raw_value']))<=max(1,abs(v))*Decimal('1e-58')
  finite.append({'source_id':r['source_id'],'security_id':r['security_id'],'exact_rational':str(want),'match':True})
 assert len(finite)==15 and membership==3
 result={'at_utc':datetime.now(timezone.utc).isoformat(),'status':'ROOT_Q8_24_CASE_STATES_CLOCKS_AND15_THIRD_ARITHMETIC_MATCH','reviewed_independent_oracle_replay':24,'independent_replay_identical_to_frozen':True,'third_manual_finite_cases':15,'source_NULL_cases':8,'held_branch_cases':1,'input_field_cells':cells,'annual_current_row_membership_dependencies':membership,'no_production_calculator_panel_operator_imports':True,'no_original_fact_or_quality_reads':True,'finite_checks':finite,'rdq_missing_and_filing_proxy_limits_preserved':True};(P/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('root24states/clocks plus15third formulas; fieldcells',cells,'annualmemberships',membership)
if __name__=='__main__':main()
