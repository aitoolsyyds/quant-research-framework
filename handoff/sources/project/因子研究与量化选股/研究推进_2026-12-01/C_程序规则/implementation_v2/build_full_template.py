"""Bind existing full-sized sources without running them or rehashing large files."""
from pathlib import Path
import json,pandas as pd,pyarrow.parquet as pq
from pipeline import HERE,digest,dump
BASE=HERE.parents[3];R=BASE/'因子研究与量化选股';S=R/'研究数据/Sharadar研究适用性审查_2026-12-01'
def ref(p):return {'path':str(p.resolve()),'sha256':digest(p)}
interface=json.loads((S/'review_batch_v2_1/batch_interface_v2_1.json').read_text())
source_manifests=[S/'review_batch_v1_manifest.json',S/'review_batch_v2/manifest.json',S/'rights_support_v1/manifest.json']
entries={}
for m in source_manifests:
 for entry in json.loads(m.read_text()).get('artifacts',[]):entries[entry['path']]={**entry,'parent_receipt':ref(m)}
paths={'quotes':interface['datasets']['quotes'],'eligibility':interface['datasets']['eligibility'],'actions':str(S/'rights_support_v1/actions_native_inputs_units_v2.parquet'),'plans':str(R/'研究框架/sharadar_batch_runs/full192_v21/research_labels/label_plans.parquet'),'scores':str(R/'研究框架/sharadar_batch_runs/full192_v21/scores.csv')}
checks_path=R/'研究框架/sharadar_batch_runs/full192_v21/FULL_CHECKS.json';checks=json.loads(checks_path.read_text())
artifacts=[]
for role,path in paths.items():
 p=Path(path)
 if str(p) in entries:
  e=entries[str(p)];artifacts.append({'path':str(p),'bytes':p.stat().st_size,'sha256':e['sha256'],'inherited_from':e['parent_receipt'],'use':role})
 else:
  key='scores.csv' if role=='scores' else 'research_labels/label_plans.parquet'
  artifacts.append({'path':str(p),'bytes':p.stat().st_size,'sha256':checks['files'][key],'inherited_from':ref(checks_path),'use':role})
D=R/'研究推进_2026-12-01/D_首批指标计算'
d_interface=json.loads((D/'input_interface.json').read_text());d_specs=json.loads((D/'factor_specs.json').read_text())
asset_run=R/'研究框架/sharadar_batch_runs/assets_full192_v21';asset_manifest=asset_run/'manifest.json';asset_data=json.loads(asset_manifest.read_text());asset_score=asset_run/'scores.csv'
artifacts.append({'path':str(asset_score),'bytes':asset_score.stat().st_size,'sha256':asset_data['files']['scores.csv'],'inherited_from':ref(asset_manifest),'use':'asset_scores'})
d_receipts={name:ref(D/name) for name in ['input_interface.json','factor_specs.json','calculator.py','manifest.json']}
d_receipts['controller_acceptance']=ref(R/'中控/新中控接手_2026-12-01/D_首批计算中控验收.json')
dump(HERE/'D_interface_binding.json',{'status':'PASS_CONTROLLER_ACCEPTED_FEATURE_INTERFACE_BOUND_NOT_RUN','interface_version':d_interface['interface_version'],'references':d_receipts,'consumer':'reuse finite old scores by factor with full v2 eligibility denominator; per-key feature reasons trace retained quality sources in input_interface','factor_versions':{key:v['definition_version'] for key,v in d_specs['factors'].items()},'numeric_recalculation_performed_here':False})
receipt=HERE/'full_input_bindings.json';dump(receipt,{'status':'INHERITED_BINDINGS_NOT_NEW_DATA_ACCEPTANCE','artifacts':artifacts,'large_file_hashes_recomputed':False,'source_version':'eligibility v2 through v2.1 interface; typed actions units v2; price boundaries inherited unchanged'})
inputs={e['use']:{'path':e['path'],'bytes':e['bytes'],'sha256':e['sha256'],'receipt':ref(receipt)} for e in artifacts}
inputs['scores']=[inputs['scores'],inputs.pop('asset_scores')]
for value in [item for v in inputs.values() for item in (v if isinstance(v,list) else [v])]:
 if Path(value['path']).suffix=='.parquet':value['rows']=pq.ParquetFile(value['path']).metadata.num_rows
schedule=pd.read_csv(interface['datasets']['schedule']);schedule['period_id']=schedule.score_month.astype(str)
schedule['signal_available_at']=(pd.to_datetime(schedule.last_month_session_close_utc,utc=True)+pd.Timedelta(seconds=1)).map(lambda t:t.isoformat());schedule['factor_id']='Mom12m'
schedule=pd.concat([schedule,schedule.assign(factor_id='AssetGrowth')],ignore_index=True)
c=json.loads((HERE/'real_case_contract.json').read_text());c.update(mode='prepare',chunk_rows=2048,inputs=inputs,snapshot_id='sharadar-v2.1-boundary-quotes-actions-units-v2',scope={'months':sorted(schedule.period_id.unique().tolist()),'security_ids':None},schedule=schedule[['period_id','factor_id','signal_available_at']].to_dict('records'),factor_metadata={factor:{'direction':spec['direction'],'definition_version':spec['definition_version']} for factor,spec in d_specs['factors'].items()},time_blocks={'development':['201001','201712'],'validation':['201801','202112'],'final_historical_review':['202201','202512']})
c['rights']=ref(S/'rights_support_v1/rights_units_v1.json');c['exceptions']=ref(Path(interface['datasets']['rights_use_exceptions']));
c['rules']['horizon_ids']=['1m','3m','6m'];c['pending_dependencies']=['controller rule/input/code freeze','data-purpose limitations and known rights routes remain explicit','D feature/interface accepted; actual effect and labels not accepted']
c['D_interface_binding']=ref(HERE/'D_interface_binding.json')
c['formal_combined_scores_binding']='WAIT_D_formal_input_v1_combined_scores_and_explicit_384_schedule'
c['pending_dependencies'].append('replace prepare two-source score refs with D combined_scores/schedule before controller formal freeze')
c['not_executed_by_building_this_file']=True
c['controller_draft_reference']=ref(R/'中控/新中控接手_2026-12-01/首批实验草案_v2.json')
dump(HERE/'full_prepare_contract.json',c)
print('created actual full-source prepare contract only; no data staging, labels or evaluation run')
