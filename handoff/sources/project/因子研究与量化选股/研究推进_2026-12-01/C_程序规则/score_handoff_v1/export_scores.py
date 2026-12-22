"""Export every accepted finite score. This module never reads labels or future trading states."""
from pathlib import Path
import argparse,hashlib,json,sys
import numpy as np,pandas as pd,pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent
BASE=ROOT.parents[3]
R=BASE/'因子研究与量化选股'
D=R/'研究推进_2026-12-01/D_首批指标计算'
FORMAL=D/'formal_input_v1'
COVERAGE=R/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2/derived/monthly_eligibility_coverage.csv'
CALENDAR=R/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
SOURCE_COLUMNS=['period_id','security_id','factor_id','score','signal_available_at']
CANONICAL_COLUMNS=['period_id','security_id','factor_id','definition_version','signal_available_at','score']
COMPAT_COLUMNS=['signal_available_at','symbol','score']
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def dump(p,obj):Path(p).write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
def ref(p):return {'path':str(Path(p).resolve()),'bytes':Path(p).stat().st_size,'sha256':sha(p)}
def aware(series):
 if series.isna().any() or any(pd.Timestamp(v).tzinfo is None for v in series):raise ValueError('all timestamps must be aware')
 return pd.to_datetime(series,utc=True)
def load_sources():
 manifest=json.loads((FORMAL/'source_manifest.json').read_text())
 for n in ['combined_scores.parquet','schedule.json','score_counts.csv']:
  m=manifest['outputs'][n];p=FORMAL/n
  if p.stat().st_size!=m['bytes'] or sha(p)!=m['sha256']:raise ValueError('fixed D source mismatch: '+n)
 dataset=pq.read_table(FORMAL/'combined_scores.parquet')
 if dataset.column_names!=SOURCE_COLUMNS:raise ValueError('score source whitelist; future fields forbidden')
 scores=dataset.to_pandas();schedule=pd.DataFrame(json.loads((FORMAL/'schedule.json').read_text()))
 expected=pd.read_csv(FORMAL/'score_counts.csv',dtype={'period_id':str})
 specs=json.loads((D/'factor_specs.json').read_text())
 if scores[SOURCE_COLUMNS[:-2]].isna().any().any() or scores.duplicated(['period_id','security_id','factor_id']).any():raise ValueError('missing/duplicate score keys')
 if not scores.security_id.str.fullmatch(r'SHARADAR:[1-9][0-9]*').all() or not scores.period_id.str.fullmatch(r'[0-9]{6}').all():raise ValueError('canonical native ID/month required')
 pd.PeriodIndex(scores.period_id,freq='M')
 if not np.isfinite(scores.score).all() or not ((scores.score>0)&(scores.score<=1)).all():raise ValueError('finite percentiles required')
 scores['signal_available_at']=aware(scores.signal_available_at).map(pd.Timestamp.isoformat)
 schedule['signal_available_at']=aware(schedule.signal_available_at).map(pd.Timestamp.isoformat)
 if schedule.duplicated(['period_id','factor_id']).any():raise ValueError('duplicate batch schedule')
 joined=scores.merge(schedule,on=['period_id','factor_id'],how='left',suffixes=('_score','_schedule'),validate='many_to_one')
 if not joined.signal_available_at_score.eq(joined.signal_available_at_schedule).all():raise ValueError('actual score clock differs from schedule')
 counts=scores.groupby(['period_id','factor_id']).size().rename('score_rows').reset_index()
 actual=expected.merge(counts,on=['period_id','factor_id'],how='outer',suffixes=('_expected','_actual'),validate='one_to_one')
 if not actual.score_rows_expected.eq(actual.score_rows_actual).all() or len(schedule)!=384 or len(scores)!=865408:raise ValueError('complete D score batches not preserved')
 return scores,schedule,expected,specs

def export(destination):
 destination=Path(destination).resolve()
 if destination==ROOT or not destination.is_relative_to(ROOT):raise ValueError('export must remain in a fresh score_handoff_v1 subdirectory')
 scores,schedule,counts,specs=load_sources()
 calendar=pd.read_csv(CALENDAR);calendar['open']=pd.to_datetime(calendar.open,utc=True);calendar['close']=pd.to_datetime(calendar.close,utc=True)
 coverage=pd.read_csv(COVERAGE,dtype={'score_month':str}).set_index('score_month')
 destination.mkdir(parents=True,exist_ok=False)
 inputs={n:ref(p) for n,p in {'D_combined_scores':FORMAL/'combined_scores.parquet','D_schedule':FORMAL/'schedule.json','D_source_manifest':FORMAL/'source_manifest.json','D_score_counts':FORMAL/'score_counts.csv','D_factor_specs':D/'factor_specs.json','eligibility_coverage':COVERAGE,'calendar':CALENDAR}.items()}
 dump(destination/'input_bindings.json',inputs)
 policy={'schema_version':'native_research_score_handoff_v1','usage':'RESEARCH_ONLY_NOT_ADOPTION_OR_EXECUTION_AUTHORIZATION','canonical_columns':CANONICAL_COLUMNS,'minimal_compatibility_columns':COMPAT_COLUMNS,'symbol_semantics':'SHARADAR native stable security ID, NOT historical exchange ticker','historical_ticker_routing':'UNPROVEN_NOT_FILLED_WITH_CURRENT_TICKER','consumer_stable_ID_support':'WAIT_JOINT_ACCEPTANCE','score_direction':'larger percentile is preferred; do not flip AssetGrowth score again','score_scale':'(0,1] same-month eligible valid-raw-value average-tie percentile; not return or portfolio weight','score_frequency':'monthly','primary_forecast_horizon':'1 calendar month','diagnostic_forecast_horizons':['3 calendar months','6 calendar months'],'universe':'conditional vendor reconstruction of historically Nasdaq-listed ordinary common equity, v2 membership through v2.1 interface; not current survivors/Nasdaq100','missing_security_in_complete_batch':'no valid score at this decision, never forward-fill prior score; positions/exits are consumer policy pending','batch_states':{'COMPLETE_NONEMPTY':'all source valid scores exported','COMPLETE_EMPTY':'source confirms complete batch with zero valid scores, not cash/exit instruction','MISSING_BATCH':'expected batch not delivered; fail receipt, do not treat as empty'},'tie_handling':'preserve average-rank ties; no Top-K tie-break or weights adopted','time_zone':'ISO8601 offset-aware UTC timestamps; market America/New_York','effective_time':'signal_available_at','expiry':'consumer policy pending; next_declared_signal_at informational; no indefinite live validity','execution_floor':'first exchange-session open strictly later than signal; no same-close execution; no fill guarantee','zero_volume_or_suspension':'future tradability not in score export; execution/position handling pending','producer_scope':'score emission only; no target weights/orders/fills/ledger','consumer_scope':'identifier namespace, batch receipt, empty/missing policy, score freshness, Top-K/ties, holdings/exit, fills and costs await joint acceptance'}
 dump(destination/'signal_contract.json',policy)
 batches=[]
 for factor,planned in schedule.groupby('factor_id',sort=True):
  planned=planned.sort_values('period_id').reset_index(drop=True)
  for i,row in enumerate(planned.itertuples(index=False)):
   frame=scores.loc[scores.factor_id.eq(factor)&scores.period_id.eq(row.period_id)].sort_values('security_id').copy()
   signal=pd.Timestamp(row.signal_available_at);session=calendar.loc[calendar.open.gt(signal)].iloc[0]
   prior=calendar.loc[calendar.close.lt(signal)].iloc[-1]
   if prior.close+pd.Timedelta(seconds=1)!=signal:raise ValueError('signal not canonical session close +1 second')
   expected_count=int(counts.loc[counts.factor_id.eq(factor)&counts.period_id.eq(row.period_id),'score_rows'].iloc[0])
   if len(frame)!=expected_count:raise ValueError('missing declared batch, never substitute an empty batch')
   folder=destination/'batches'/factor/row.period_id;folder.mkdir(parents=True,exist_ok=False)
   version=specs['factors'][factor]['definition_version'];frame['definition_version']=version
   canonical=frame[CANONICAL_COLUMNS];compat=frame[['signal_available_at','security_id','score']].rename(columns={'security_id':'symbol'})[COMPAT_COLUMNS]
   canonical.to_csv(folder/'scores.csv',index=False,float_format='%.17g');compat.to_csv(folder/'signals_minimal.csv',index=False,float_format='%.17g')
   eligible=int(coverage.loc[row.period_id,'eligible'])
   metadata={'batch_id':f'native-research-v1:{factor}:{row.period_id}','batch_status':'COMPLETE_NONEMPTY' if len(frame) else 'COMPLETE_EMPTY','complete_batch':True,'period_id':row.period_id,'factor_id':factor,'definition_version':version,'rows':len(frame),'eligible_denominator':eligible,'eligible_without_valid_score':eligible-len(frame),'signal_available_at':row.signal_available_at,'market_time_zone':'America/New_York','timestamp_zone':'UTC','effective_from':row.signal_available_at,'valid_until':None,'validity_status':'CONSUMER_POLICY_PENDING_HISTORICAL_DECISION_BATCH_ONLY','next_declared_signal_at':planned.iloc[i+1].signal_available_at if i+1<len(planned) else None,'earliest_execution_at':session.open.isoformat(),'earliest_execution_session_date':session.session_date,'score_month_last_session':prior.session_date,'price_or_fill_guaranteed':False,'forecast_horizons_months':{'primary':1,'diagnostic':[3,6]},'raw_factor_direction':specs['factors'][factor]['direction'],'export_score_direction':'HIGHER_IS_PREFERRED_ALREADY_ORIENTED','percentile_ties':'AVERAGE_RANK_PRESERVED','security_namespace':'SHARADAR:<permaticker> native class','symbol_projection':'STABLE_ID_NOT_HISTORICAL_TICKER','historical_ticker_mapping_status':'WAIT_NOT_ASSERTED','consumer_acceptance':'WAIT','usage':'RESEARCH_ONLY_NO_ADOPTION_WEIGHTS_OR_ORDERS','universe_version':'conditional_native_Nasdaq_common_v2_via_v2.1','source_ref':inputs['D_combined_scores'],'source_schedule_ref':inputs['D_schedule'],'files':{'scores.csv':ref(folder/'scores.csv'),'signals_minimal.csv':ref(folder/'signals_minimal.csv')}}
   dump(folder/'metadata.json',metadata)
   batches.append({'batch_id':metadata['batch_id'],'period_id':row.period_id,'factor_id':factor,'definition_version':version,'rows':len(frame),'status':metadata['batch_status'],'metadata':ref(folder/'metadata.json')})
 pd.DataFrame([{k:b[k] for k in ['batch_id','period_id','factor_id','definition_version','rows','status']} for b in batches]).to_csv(destination/'batch_index.csv',index=False)
 manifest={'status':'EXPORTED_RESEARCH_SCORES_PENDING_READBACK','batches':batches,'rows':sum(b['rows'] for b in batches),'factor_rows':{str(k):int(v) for k,v in scores.groupby('factor_id').size().items()},'batch_count':len(batches),'period_count':schedule.period_id.nunique(),'producer_code':ref(Path(__file__)),'command':f'{sys.executable} {Path(__file__)} --export-dir {destination}','source_bindings_ref':ref(destination/'input_bindings.json'),'contract_ref':ref(destination/'signal_contract.json'),'index_ref':ref(destination/'batch_index.csv'),'no_label_inputs_used':True,'no_new_factor_computation':True,'no_target_or_order_outputs':True}
 dump(destination/'manifest.json',manifest)
 print(json.dumps({'export_directory':str(destination),'batches':len(batches),'rows':manifest['rows']},ensure_ascii=False))
if __name__=='__main__':
 parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--export-dir',type=Path,default=ROOT/'export');args=parser.parse_args();export(args.export_dir)
