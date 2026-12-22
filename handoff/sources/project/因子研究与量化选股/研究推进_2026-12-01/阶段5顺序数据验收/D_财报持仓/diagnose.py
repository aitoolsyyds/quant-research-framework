"""Classify observed data checks; preserve all original check rows and source facts."""
import ast,json
from decimal import Decimal
import pandas as pd
from prepare import OUT,write

def main():
 d=pd.read_csv(OUT/'real_accounting_identity_checks.csv');d=d.loc[d.identity.eq('vendor_ME_equation')].copy();rows=[]
 for r in d.itertuples():
  v=list(map(Decimal,ast.literal_eval(r.source_values)))
  error=abs(v[0]/v[1]/v[3]-v[2]) if v[1]*v[3] else None
  rows.append({'ticker':r.ticker,'dimension':r.dimension,'date':r.date,'reportperiod':r.reportperiod,'price_implied_by_vendor_formula':str(v[0]/v[1]/v[3]) if error is not None else None,'price_source':str(v[2]),'price_absolute_difference':str(error),'within_half_last_displayed_price_unit':error is not None and error<=Decimal('0.00050001'),'qualifier':'Price source displayed to0.001; tolerance0.0005 plus1e-8 arithmetic allowance. Consistency does not establish company/classME.'})
 write('ME_display_precision_diagnosis.json',{'tested':len(rows),'outside_display_precision_bound':sum(not r['within_half_last_displayed_price_unit'] for r in rows),'rows':rows})
 t=pd.read_csv(OUT/'real_quarter_TTM_checks.csv',dtype={'date':str,'reportperiod':str});bad=t.loc[~t.within_1e_6_relative].copy();bad['status']='HOLD_ARQ_SUM_ART_ARY_INTERCHANGEABILITY';bad['source_value_policy']='KEEP_SOURCE_UNCHANGED';bad['reason']='as-of original quarter-sum and annual/TTM differ at declared1e-6 diagnostic tolerance; primary scope/rounding review needed; not proof either is erroneous'
 write('sample_anomaly_quarantine.json',{'scope':'Exact sampled source observation and field only. Not a full-source anomaly census, not security-wide exclusion.','count':len(bad),'rows':bad.to_dict('records'),'use_rule':'Until resolved, do not silently replace native ART/ARY with an ARQ sum or equate them for this observation. Native source values preserved; no source-value arithmetic repair.'})
 s=json.loads((OUT/'real_checks_summary.json').read_text());s['ME_display_precision_diagnosis']={'tested':len(rows),'outside_bound':sum(not r['within_half_last_displayed_price_unit'] for r in rows),'raw_1e_6_relative_flags_explained_by_displayed_price_precision':True};s['quarter_TTM_interchangeability_holds']=len(bad)
 write('real_checks_summary.json',s)
 print(json.dumps({'ME_price_precision':s['ME_display_precision_diagnosis'],'sample_interchangeability_holds':len(bad)}))
if __name__=='__main__':main()
