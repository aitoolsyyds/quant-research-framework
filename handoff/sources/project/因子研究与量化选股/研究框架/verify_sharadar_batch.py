"""Read actual engineering batch; validate wiring without outcome-based evaluation."""
from pathlib import Path
import json
import numpy as np
import pandas as pd

from sharadar_batch import ROOT,SOURCE,digest,native_score
from sharadar_assets import build_asset_batch
from evaluation import blend_complete

r=ROOT/'sharadar_batch_runs/mom_wiring_v2'
m=json.loads((r/'manifest.json').read_text());quality=pd.read_parquet(r/'Mom12m_quality.parquet')
scores=pd.read_csv(r/'scores.csv',dtype={'period_id':str});plans=pd.read_parquet(r/'research_labels/label_plans.parquet')
checks=[]
def check(name,condition):
    assert condition,name
    checks.append({'check':name,'status':'PASS'})
check('all three source-month denominators preserved',len(quality)==21052*3 and not quality.duplicated(['security_id','score_month']).any())
check('independent label plans cover every eligible key even without factor score',len(plans)==int(quality.eligible.sum())*3 and len(plans)>len(scores)*3)
check('no outcomes in score whitelist',set(scores)=={'security_id','period_id','factor_id','score','signal_available_at'} and scores.security_id.str.startswith('SHARADAR:').all())
check('entry strictly after actual score clock; exact horizons remain',pd.to_datetime(plans.expected_entry_at,utc=True).gt(pd.to_datetime(plans.signal_available_at,utc=True)).all() and set(plans.horizon_id)=={'1m','3m','6m'})
check('original core rank reused without CRSP IDs escaping',np.allclose(quality.groupby('score_month').oriented_value.rank(method='average',pct=True).fillna(-1),quality.score.fillna(-1)))
# Same-key real company inputs: only this limited branch proof, not Nasdaq coverage evidence.
paths=json.loads((SOURCE/'batch_interface.json').read_text())['datasets']
annual=pd.read_parquet(paths['annual_assets']);actual_ids=set(annual.loc[annual.canonical_ticker.isin(['AAPL','MSFT']),'permaticker'].astype(int))
selected=quality.loc[quality.score_month.eq(202008)&quality.permaticker.isin(actual_ids),['security_id','permaticker','score_month','eligible','eligibility_reason']]
interface=json.loads((SOURCE/'batch_interface.json').read_text())
cal=pd.read_csv(interface['calendar']['path']).rename(columns={'close':'close_at','open':'open_at'})
cal.session_date=pd.to_datetime(cal.session_date).dt.strftime('%Y-%m-%d')
clock=pd.Timestamp(quality.loc[quality.score_month.eq(202008),'signal_available_at'].iloc[0])
assets=build_asset_batch(selected,annual.loc[annual.permaticker.isin(actual_ids)],cal,{202008:clock},pd.read_csv(paths['financial_reliability_notices'],keep_default_na=False),json.loads(Path(paths['KHC_asset_version_overlay']).read_text()))
ranked=native_score(assets,'AssetGrowth',-1)
check('real ARY branch reuses direction and score core',len(assets)==2 and ranked.score.notna().all() and np.allclose(ranked.oriented_value,-ranked.raw_value))
ary=ranked[['security_id','score_month','factor_id','score']].rename(columns={'score_month':'period_id'});ary.period_id=ary.period_id.astype(str)
common,availability=blend_complete(pd.concat([scores[['security_id','period_id','factor_id','score']],ary],ignore_index=True),['Mom12m','AssetGrowth'],{'Mom12m':.5,'AssetGrowth':.5})
blend=common.loc[common.factor_id.str.startswith('blend:')]
check('existing blend kernel uses common score keys without any labels',len(blend)==2 and int(availability.all_factors_present.sum())==2)
assets.to_parquet(r/'AssetGrowth_two_class_branch_proof.parquet',index=False)
result={'scope':'batch_wiring_engineering_only','checks':checks,'source_membership':'v1_not_formal_pending_data_v2','formal_evaluation':False,'asset_branch':'two real classes only; generic batch function not full-universe accepted','source_binding':m['source'],'batch_manifest_sha256':digest(r/'manifest.json'),'code':{name:digest(ROOT/name) for name in ['sharadar_batch.py','sharadar_assets.py','verify_sharadar_batch.py']}}
(r/'wiring_checks.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'checks':len(checks),'asset_branch_rows':len(assets),'common_blend_rows':len(blend),'formal_evaluation':False}))
