import json,sys
from pathlib import Path
import pandas as pd
from regressions import load,P,BASE
ROOT=BASE.parents[3];BOARD=ROOT/'因子研究与量化选股';D=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived'
def main():
 old=load(BASE/'financial_interface.py');new=load(P/'financial_interface.py');data=json.loads((BASE/'real_boundary_samples.json').read_text())['fundamentals'];facts=pd.DataFrame(data)
 cards=[c for c in json.loads((BASE/'field_demand.json').read_text()) if c['field']=='assets'];master=pd.read_csv(D/'security_master_native.csv',dtype=str,keep_default_na=False);sessions=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').rename(columns={'close':'close_at'});notices=pd.read_csv(D/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);overlay=json.loads((D/'KHC_Assets_original_correction_overlay.json').read_text());checks=[]
 selected=facts.loc[facts.dimension.isin(['ARY','ARQ','ART'])].sort_values('date').groupby(['ticker','dimension'],as_index=False).head(1)
 for r in selected.to_dict('records'):
  a=old.normalize_facts(pd.DataFrame([r]),cards,master,sessions,'2026-12-01T22:00:00Z',notices.iloc[:0],None)[0];b=new.normalize_facts(pd.DataFrame([r]),cards,master,sessions,'2026-12-01T22:00:00Z',notices.iloc[:0],None)[0]
  same=all(a[k]==b[k] for k in ['security_id','value','status','available_at','filing_date','fiscalperiod']);checks.append({'case':'real_native_compatibility','ticker':r['ticker'],'dimension':r['dimension'],'fiscalperiod':r['fiscalperiod'],'date':r['date'],'pass':same,'before':a,'after':b})
 k=facts.loc[facts.ticker.eq('KHC') & facts.dimension.eq('ARY') & facts.reportperiod.eq('2017-12-30')].sort_values('date').head(1)
 for clock,expected,value in [('2018-03-01T22:00:00Z','valid_native_fact','120232000000'),('2019-05-07T22:00:00Z','known_dependent_asset_nonreliance',None),('2019-06-10T22:00:00Z','valid_native_fact','120092000000')]:
  out=new.normalize_facts(k,cards,master,sessions,clock,notices,overlay)[0];checks.append({'case':'KHC_primary_boundary','clock':clock,'pass':out['status']==expected and out['value']==value,'output':out})
 subset=facts.loc[facts.dimension.isin(['ARY','ARQ','ART'])];bad=subset.loc[(subset.dimension.eq('ARY') & ~subset.fiscalperiod.str.fullmatch(r'\d{4}-FY')) | (subset.dimension.isin(['ARQ','ART']) & ~subset.fiscalperiod.str.fullmatch(r'\d{4}-Q[1-4]'))]
 result={'status':'PASS' if all(c['pass'] for c in checks) and bad.empty else 'ISSUES','checks':checks,'checked_real_rows':len(checks),'saved_sample_label_check':{'AR_rows':len(subset),'invalid_under_new_contract':len(bad),'scope':'only saved6-security samples; not a fresh source-wide census'},'no_source_scan_or_new_factor':True}
 (P/'real_sample_review.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:result[k]for k in ['status','checked_real_rows','saved_sample_label_check']}));assert result['status']=='PASS'
if __name__=='__main__':main()
