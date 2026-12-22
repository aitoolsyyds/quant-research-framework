"""Create explicit mechanism fixtures and one retained real AAPL wealth engineering case."""
from pathlib import Path
import json,hashlib
import numpy as np,pandas as pd,pyarrow.parquet as pq
from pipeline import HERE,dump,digest
BASE=HERE.parents[3];R=BASE/'因子研究与量化选股';B=R/'研究推进_2026-12-01/B_数据适配';SOURCE=R/'研究数据/Sharadar研究适用性审查_2026-12-01'

def ref(p):return {'path':str(p.resolve()),'sha256':digest(p),'bytes':p.stat().st_size}
def store(directory,name,obj):
 p=directory/(name+('.csv' if isinstance(obj,pd.DataFrame) else '.json'))
 if isinstance(obj,pd.DataFrame):obj.to_csv(p,index=False)
 else:dump(p,obj)
 return ref(p)

def contract(directory,inputs,months,mode,ids=None):
 empty=store(directory,'empty',[])
 policy=HERE.parent/'implementation_v1/buyer_role_policy.json'
 unitdict=SOURCE/'rights_support_v1/action_type_unit_contract.csv'
 return {'mode':mode,'chunk_rows':37,'snapshot_id':'retained_snapshot_2026-12-01_engineering_only' if mode=='real_local' else 'ARTIFICIAL_PROGRAM_FIXTURE_ONLY','inputs':inputs,'rights':empty,'exceptions':empty,'buyer_role_policy':ref(policy),'unit_dictionary':ref(unitdict),'scope':{'months':months,'security_ids':ids},'schedule':[{'period_id':m,'factor_id':'PROGRAM_MECHANISM_ONLY','signal_available_at':pd.Timestamp(m+'01',tz='UTC').isoformat()} for m in months],'rules':{'horizon_ids':['1m'],'group_count':5,'tie_policy':'block_spread','min_scores':100,'min_pairs':80,'min_group_labels':10,'min_coverage':0.8},'label_as_of':'2026-11-27T23:59:59Z','factor_metadata':{'PROGRAM_MECHANISM_ONLY':{'direction':1,'definition_version':'artificial_score_not_factor_claim'}},'time_blocks':{'engineering_development':[min(months),max(months)]}}

def main():
 fixtures=HERE/'fixtures';fixtures.mkdir(exist_ok=True)
 months=['201901','201902'];ids=list(range(900000,901201));plans=[];scores=[];eligible=[];quotes=[]
 dates=['2019-02-01','2019-03-01','2019-04-01']
 for sid in ids:
  for j,date in enumerate(dates):
   # Mechanism data with missing exit on last security; never source market data.
   if sid==ids[-1] and j==2:continue
   quotes.append({'permaticker':sid,'date':date,'open':10.+j*(sid-ids[0]+1)/10000,'zero_volume':False})
  for k,m in enumerate(months):
   signal=pd.Timestamp(m+'01',tz='UTC').isoformat();name=f'SHARADAR:{sid}'
   plans.append({'period_id':m,'security_id':name,'horizon_id':'1m','signal_available_at':signal,'expected_entry_at':dates[k]+'T14:30:00Z','expected_exit_at':dates[k+1]+'T14:30:00Z'})
   scores.append({'period_id':m,'security_id':name,'factor_id':'PROGRAM_MECHANISM_ONLY','score':(sid-ids[0]+1)/len(ids),'signal_available_at':signal})
   eligible.append({'period_id':m,'security_id':name,'eligible':True,'eligibility_reason':'','padding_ignored_source_column':'x'*1800})
 for sid in range(990000,990017):
  for m in months:eligible.append({'period_id':m,'security_id':f'SHARADAR:{sid}','eligible':False,'eligibility_reason':'fixture_ineligible','padding_ignored_source_column':'x'*1800})
 actions=pd.DataFrame(columns=['permaticker','date','action','value_numeric','source_unit_mode','economic_role','allowed_route','official_unittype'])
 inputs={n:store(fixtures,n,pd.DataFrame(v) if isinstance(v,list) else v) for n,v in {'plans':plans,'scores':scores,'eligibility':eligible,'quotes':quotes,'actions':actions}.items()}
 manifest=fixtures/'source_receipts.json';dump(manifest,{'artifacts':list(inputs.values())})
 for value in inputs.values():
  if value['bytes']>2_000_000:value['receipt']=ref(manifest)
 c=contract(fixtures,inputs,months,'program_fixture');dump(HERE/'fixture_contract.json',c)
 # Real numeric case from fixed small source extracts. Score/eligibility are engineering placeholders.
 real=HERE/'real_case_inputs';real.mkdir(exist_ok=True)
 price_path=R/'研究框架/sharadar_engineering_v2/prices.csv'
 p=pd.read_csv(price_path);p=p.loc[p.date.isin(['2020-06-01','2020-09-01'])].copy();p['permaticker']=199059;p['zero_volume']=p.volume.eq(0)
 action_path=SOURCE/'rights_support_v1/actions_native_inputs_units_v2.parquet'
 a=pq.read_table(action_path,filters=[('permaticker','=',199059),('date','>=','2020-06-01'),('date','<=','2020-09-01')]).to_pandas()
 cols=['permaticker','date','action','value_numeric','source_unit_mode','economic_role','allowed_route','official_unittype']
 signal='2020-05-29T20:00:01Z';month='202005';sid='SHARADAR:199059'
 plans=pd.DataFrame([dict(period_id=month,security_id=sid,horizon_id='3m',signal_available_at=signal,expected_entry_at='2020-06-01T13:30:00Z',expected_exit_at='2020-09-01T13:30:00Z')])
 scores=pd.DataFrame([dict(period_id=month,security_id=sid,factor_id='PROGRAM_MECHANISM_ONLY',score=1.,signal_available_at=signal)])
 eligible=pd.DataFrame([dict(period_id=month,security_id=sid,eligible=True,eligibility_reason='engineering_case_only_not_historical_pool_certification')])
 inputs={n:store(real,n,v) for n,v in {'plans':plans,'scores':scores,'eligibility':eligible,'quotes':p[['permaticker','date','open','zero_volume']],'actions':a[cols]}.items()}
 c=contract(real,inputs,[month],'real_local',[sid]);c['schedule'][0]['signal_available_at']=signal;c['rules']['horizon_ids']=['3m'];dump(HERE/'real_case_contract.json',c)
 receipts={'scope':'real_quote_and_typed_action_arithmetic_only; scores and eligibility are explicit engineering placeholders','prices':ref(price_path),'actions':{'path':str(action_path),'inherited_sha256':next(e['sha256'] for e in json.loads((SOURCE/'rights_support_v1/manifest.json').read_text())['artifacts'] if e['path']==str(action_path)),'filter':'permaticker=199059, dates 2020-06-01..2020-09-01','rows_consumed':len(a)},'expected_wealth':{'entry':'79.438','exit':'132.965','cash':'0.205','split_multiplier':1},'no_real_factor_score_or_predictive_claim':True}
 dump(HERE/'real_case_sources.json',receipts)
 # Source layout: footer only, not full input loading or byte hashing.
 interface=json.loads((SOURCE/'review_batch_v2_1/batch_interface_v2_1.json').read_text())
 layout={}
 for role,path in {'quotes':interface['datasets']['quotes'],'eligibility':interface['datasets']['eligibility'],'actions':str(action_path),'plans':str(R/'研究框架/sharadar_batch_runs/full192_v21/research_labels/label_plans.parquet')}.items():
  f=pq.ParquetFile(path);layout[role]={'path':path,'bytes':Path(path).stat().st_size,'rows':f.metadata.num_rows,'row_groups':f.num_row_groups,'schema':str(f.schema_arrow),'full_hash_recomputed':False}
 dump(HERE/'real_source_layout.json',layout)
 print('created program fixtures: 2402 planned labels; source eligibility CSV >2MB; one real AAPL wealth case')
if __name__=='__main__':main()
