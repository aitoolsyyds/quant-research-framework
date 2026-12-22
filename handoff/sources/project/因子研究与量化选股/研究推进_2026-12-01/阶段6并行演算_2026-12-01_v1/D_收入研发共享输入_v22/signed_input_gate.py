"""Exact adopted two-source input-preparation boundary; unchanged original registry."""
import hashlib,json,sys
from pathlib import Path
P=Path(__file__).resolve().parent;BASE=P.parent;RUN=BASE.parent;BOARD=RUN.parent;S5=RUN/'阶段5顺序数据验收'
AUTH=BOARD/'中控/新中控接手_2026-12-01/财报收入研发两项具名口径及共享投影中控授权_v1.json'
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
SOURCES=['OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility'];VERSION=['SHARADAR_NASDAQ_ARY_USD_REVENUE_GROWTH_ORDINAL_6M_V21','SHARADAR_NASDAQ_ARY_USD_SALES_RD_INTENSITY_OLS8_6M_V21']
def require(config):
 # Only code/public metadata hashes here. Never source payload/cache hash/decode.
 assert config['purpose']=='stage6_shared_input_preparation_only'and config['source_ids']==SOURCES and config['project_versions']==VERSION
 assert config['period_id']=='202012'and config['decision_at']=='2021-01-04T21:00:00+00:00'and config['dimensions']==['ARY']
 assert config['numeric_fields']==['revenue','revenueusd','rnd'] and config['native_universe']=='PINNED_HISTORICAL_CANONICAL18_MONTH_UNION_WITH_UNRESOLVED_QUARANTINE_NOT_CURRENT_SURVIVORS'
 assert sha(AUTH)==config['authorization']['sha256']and str(AUTH)==config['authorization']['path'];a=json.loads(AUTH.read_text())
 assert a['status']=='CONTROLLER_ADOPT_TWO_EXPLICIT_NATIVE_COHORT_CONTRACTS_AND_AUTHORIZE_INPUT_PROJECTION_ONLY'and a['source_ids']==SOURCES and a['native_project_versions']==VERSION and not a['source_original_equivalence']
 for key in ['adopted_contract','plan','public_evidence','metadata_review']:
  pin=a[key];assert sha(pin['path'])==pin['sha256'];assert config[key]==pin
 assert config['budgets']==a['budgets']and config['eligibility_budget']==a['additional_eligibility_budget']
 assert a['inputs']['allowed_numeric_fields']==config['numeric_fields']
 sys.path.insert(0,str(S5/'A_阶段5统一入口收尾_v1'));from reader import Stage5Reader
 reader=Stage5Reader();ident=reader.guard_identity();assert ident==config['registry_identity']
 approval=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';pin={'path':str(approval),'sha256':sha(approval)}
 sourcepin=config['original_roles'];assert sha(sourcepin['path'])==sourcepin['sha256'];rows=json.loads(Path(sourcepin['path']).read_text())['rows'];original={r['source_id']:r for r in rows};decisions=[]
 for sid in SOURCES:
  assert original[sid]['source_version']=='9f053398c4995651d822e90d81526d0644c6f3e5'
  seen=set()
  for r in original[sid]['original_author_roles']:
   if r['input']in seen:continue
   seen.add(r['input']);d=reader.read_for_use(sid,r['input'],purpose='stage6_numeric_validation',**ident,binding={'fields':r['actual_fields']},stage5_approval=pin)
   assert d.allowed;decisions.append({'source_id':sid,'role':r['input'],'original_fields':r['actual_fields'],'original_decision':d.code})
 expected={'MeanRankRevGrowth.revenue':'fundamentals.revenueusd official alreadyUSD scale0; no manualFX','RDAbility.sale_growth':'fundamentals.revenueusd official alreadyUSD scale0','RDAbility.rd_intensity':'fundamentals.rnd / fundamentals.revenue same row native reporting currency scale0'}
 assert a['role_deltas']==expected and config['role_deltas']==expected
 cards=reader.field_contracts('fundamentals',config['numeric_fields'])
 for r in cards:
  assert r['Arrow_type']=='decimal256(76, 18)'and r['consumer_scale_power10']==0
  assert r['currency_basis']==('USD'if r['source_field']=='revenueusd'else'NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED')
 return {'status':'ALLOW_INPUT_ONLY_ORIGINAL_8_QUALIFICATIONS_AND_EXACT_ADOPTION_BEFORE_BODY','original_qualifications':decisions,'units':cards,'identity':ident,'authorization_sha256':config['authorization']['sha256'],'no_math_permission':True}
