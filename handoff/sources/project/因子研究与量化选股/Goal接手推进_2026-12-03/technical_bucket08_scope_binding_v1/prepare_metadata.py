"""Select only from qualification/index metadata after adopted input clock QA."""
from pathlib import Path
import json,ast,io,gzip,csv
from datetime import datetime
import numpy as np
import generic as g
HERE=g.HERE;GOAL=HERE.parent;INV=GOAL/'technical_remaining_buckets_scope_v1';QA=GOAL/'technical_bucket08_clock_audit_v1'
def save(p,x):
 if p.exists():p.write_bytes(g.wire(x)+b'\n');return g.pin(p)
 return g.save(p,x)

def main():
 g.need(not (HERE/'RELEASE.json').exists(),'FROZEN_NO_REGENERATION');adoptref=g.pin(QA/'ROOT_ACCEPTANCE.json');adopt=json.loads(g.checked(adoptref));g.need(adopt['old_index_unchanged'] and adopt['metadata_missing_not_default_filled'] and adopt['formal_credit']==0,'REAL_CLOCK_INPUT_ADOPTION')
 for ref in adopt['native_exits'].values():
  receipt=json.loads(g.checked(ref));g.need(receipt['source']=='OWN_SUBPROCESS_WAIT' and receipt['native_exit']==0 and receipt['reason'] is None,'REAL_CLOCK_NATIVE0')
 side=json.loads(g.checked(adopt['sidecar']));g.need(side['counts']['rows']==790079 and side['counts']['base_clock_inconsistency_rows']==side['counts']['assumed_clock_unknown']==side['counts']['namespace_not_one']==side['counts']['actual_published_not_null']==side['counts']['actual_available_not_null']==0,'MEASURED_CLOCK_COUNTERS')
 oldindex=json.loads(g.checked(side['source_index']));index=json.loads(g.checked(adopt['normalized_copy']));without=dict(index);g.need(without.pop('base_clock_inconsistency_rows')==0 and without==oldindex,'ONLY_MEASURED_CLOCK_FIELD_ADDED')
 g.need(index['duplicate_native_date_rows']==[],'A73_EXPLICIT_EMPTY_DUPLICATE_LIST');selector_index=index|dict(duplicate_native_date_rows=len(index['duplicate_native_date_rows']));save(HERE/'SELECTOR_REPRESENTATION.json',dict(native_index=adopt['normalized_copy'],source_field='duplicate_native_date_rows',source_value=[],selector_count=len(index['duplicate_native_date_rows']),canonical_index_modified=False,reason='A73 records duplicates as a list; original D74 selector expects a count. Empty-list length is exact0, not missing default.',effects=False))
 carrier=json.loads((INV/'CARRIER_08.json').read_bytes());complete=json.loads(g.checked(carrier['input_complete']));calendar=json.loads((INV/'SUMMARY.json').read_bytes())['calendar'];controls=complete['controls']+[carrier['input_complete'],calendar,adoptref,adopt['normalized_copy'],adopt['sidecar'],adopt['audit']];commits=[]
 for part in carrier['parts']:
  ref=g.pin(Path(part['path']).with_suffix('.commit.json'));commit=json.loads(g.checked(ref));g.need(commit['facts']==part and commit['run_id']==index['run_id'] and commit['typed_roundtrip'] and commit['one_row_group_per_native'],'A73_COMMIT_BINDING');commits.append(ref)
 controls+=commits;controls={x['path']:x for x in controls};carrier.update(native_index=adopt['normalized_copy'],calendar=calendar,input_controls=list(controls.values()),issues=[],clock_input_adoption=adoptref,original_inventory=g.pin(INV/'CARRIER_08.json'),prior_quote_clock_qa=True,quote_payload_reads_this_stage=0,quote_content_rechecked_this_stage=False)
 carrierref=save(HERE/'CARRIER_08.json',carrier);catalog=GOAL/'technical_generic_scope_execution_v2/CATALOG.json';(HERE/'CATALOG.json').write_bytes(catalog.read_bytes())
 cal=list(csv.DictReader(io.TextIOWrapper(gzip.GzipFile(fileobj=io.BytesIO(g.checked(calendar))),encoding='utf-8-sig')));clocks={r['session_date']:datetime.fromisoformat(s['close'].replace('Z','+00:00')) for r,s in zip(cal,cal[1:]) if '1997-12-31'<=r['session_date']<='2025-12-31'}
 import importlib.util
 spec=importlib.util.spec_from_file_location('_frozen_inventory_metadata_helpers',INV/'inventory.py');helper=importlib.util.module_from_spec(spec);spec.loader.exec_module(helper)
 jobs=[]
 for year in map(str,range(2010,2026)):
  oldscope_ref=g.pin(INV/f'bucket_08/{year}/SCOPE.json');scope=json.loads(g.checked(oldscope_ref));idx=json.loads(g.checked(scope['qualification_index']));days=[x['observation_session'] for x in idx['appointments']]
  with np.load(io.BytesIO(g.checked(scope['qualification_array'])),allow_pickle=False) as z:
   ids=z['native'];states=z['state'];g.need(states.shape==(len(days),21052),'FROZEN_SCOPE_QUALIFICATION');targets={int(ids[j]):[days[i] for i in np.flatnonzero(states[:,j]==1)] for j in np.flatnonzero(ids%64==8) if (states[:,j]==1).any()}
  ns=helper.selectors(year);earliest=ns['metadata_boundaries'](selector_index,targets);coords,missing=ns['sample_selection'](days,targets,earliest,index['observations'],{d:t for d,t in clocks.items() if d<=year+'-12-31'});g.need(316*sum(map(len,targets.values()))==scope['keys'],'OLD_SCOPE_KEYS_UNCHANGED')
  own=HERE/'metadata'/year;own.mkdir(parents=True);pre=dict(status='PRESPECIFIED_BEFORE_FACTOR_PRODUCTION_METADATA_SELECTION_AFTER_INPUT_CLOCK_QA',year=year,bucket=8,samples=coords,sample_coordinates=len(coords),sample_cases=4*len(coords),true_no_history_pairs=len(missing),target_sha256=__import__('hashlib').sha256(g.wire({str(n):ds for n,ds in targets.items()})).hexdigest(),selection_source=g.pin(helper.PIPE/'validation/price265_2010_44/plan.py'),year_boundaries=[year+'-01-01',str(int(year)-1)+'-07-01'],prior_quote_clock_qa=True,quote_payload_reads_this_stage=0,selection_used_quote_values=False,selection_used_factor_outputs=False,before_factor_production=True,efficacy_authorized=False,effects=False);preref=save(own/'PRESPECIFIED_READY.json',pre)
  scope.update(status='READY_METADATA_ONLY',carrier=carrierref,prespecified=preref,issues=[],clock_input_adoption=adoptref,old_inventory_scope=oldscope_ref,prior_quote_clock_qa=True,selection_before_factor_production_not_before_all_quotes=True,runtime_ready=False,formal_increment=0);scope_ref=save(own/'SCOPE.json',scope);jobs.append(dict(bucket=8,year=year,inventory_scope=scope_ref,carrier_binding=carrierref,keys=scope['keys'],natives=scope['qualified_natives'],sample_cases=pre['sample_cases'],write_path=str(HERE/'scopes/bucket_08'/year),registered=False))
 original=json.loads((GOAL/'technical_generic_scope_execution_v2/PLAN.json').read_bytes());g.need(not ({(x['bucket'],x['year']) for x in jobs}&{(x['bucket'],x['year']) for x in original['scopes']}),'DISJOINT_FROM960');full=json.loads((INV/'SUMMARY.json').read_bytes());g.need(sum(x['keys'] for x in jobs)==60588576 and sum(x['keys'] for x in jobs)+original['keys']+full['excluded44_keys']+full['keys_by_status']['CENSUS_AXIS_ADAPTER_REQUIRED']+full['keys_by_status']['OVERLAY_ADAPTER_REQUIRED']==full['full1024_keys'],'EXACT1024_AXIS_RECONCILIATION')
 save(HERE/'PLAN.json',dict(status='INCREMENTAL16_SCOPE_CLOCK_ADOPTED_METADATA_NOT_FACTOR_PRODUCTION',scopes=jobs,scope_count=16,keys=sum(x['keys'] for x in jobs),sample_cases=sum(x['sample_cases'] for x in jobs),shared_executor_release=g.pin(GOAL/'technical_generic_scope_execution_v2/RELEASE.json'),clock_input_adoption=adoptref,disjoint_from960=True,ready_plan_union_scopes=976,full1024_keys=full['full1024_keys'],remaining_overlay_axis_scopes=32,existing44_scopes=16,prior_quote_clock_qa=True,selection_uses_quote_values=False,oracle_calls=0,production_calls=0,formal_increment=0,effects=False))
 dependencies=json.loads((GOAL/'technical_generic_scope_execution_v2/DEPENDENCIES.json').read_bytes());refs={x['path']:x for x in dependencies['pins']}
 for ref in controls.values():refs[ref['path']]=ref
 for path in [HERE/'generic.py',HERE/'recover.py',HERE/'run.py',GOAL/'technical_generic_scope_execution_v2/generic.py',GOAL/'technical_generic_scope_execution_v2/recover.py',GOAL/'technical_generic_scope_execution_v2/run.py',QA/'ROOT_ACCEPTANCE.json']:
  ref=g.pin(path);refs[ref['path']]=ref
 save(HERE/'DEPENDENCIES.json',dict(status='SHARED_V2_CODE_AND_BUCKET8_INPUT_SIDECARS_BOUND',pins=sorted(refs.values(),key=lambda x:x['path']),quote_payload_reads_this_stage=0,effects=False));print(json.dumps(dict(scopes=16,keys=sum(x['keys'] for x in jobs),sample_cases=sum(x['sample_cases'] for x in jobs),quote_payload_reads_this_stage=0,prior_quote_clock_qa=True)))
if __name__=='__main__':main()
