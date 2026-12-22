"""Only adopted28 oldyear controls; no quote/value/reselection work."""
from pathlib import Path
import json
import generic as g
HERE=g.HERE;GOAL=HERE.parent;REVIEW=GOAL/'technical_bucket27_30_binding_review_v1';INV=GOAL/'technical_remaining_buckets_scope_v1'
def main():
 g.need(not(HERE/'RELEASE.json').exists(),'FROZEN_NO_REGENERATION')
 adoptref=g.pin(REVIEW/'ROOT_CENSUS_BINDING_ACCEPTANCE.json');adopt=json.loads(g.checked(adoptref));g.need(adopt['scopes']==28 and adopt['keys']==86742000 and adopt['quote_payload_reads']==0,'ROOT_EXACT28_ADOPTION')
 calendar=json.loads((INV/'SUMMARY.json').read_bytes())['calendar'];carrierrefs={};controls={};byadopt={(r['bucket'],str(r['year'])):r for r in adopt['records']}
 def keep(ref):controls[ref['path']]=ref
 keep(adoptref);keep(calendar)
 for bucket,native in[(27,641563),(30,641950)]:
  basepath=INV/f'CARRIER_{bucket}.json';carrier=json.loads(basepath.read_bytes());binding=json.loads((REVIEW/f'BINDING_{bucket}.json').read_bytes());index=json.loads(g.checked(carrier['native_index']));oldcensus=json.loads(g.checked(carrier['census']));newcensus=json.loads(g.checked(binding['candidate_census']))
  g.need(binding['original_census']==carrier['census']and binding['native_index_unchanged']==carrier['native_index'],'ONLY_CENSUS_BINDING');g.need(native in index['natives_without_observations']and str(native)not in index['observations'],'EXISTING_KNOWN_ABSENCE')
  g.need([r for r in newcensus['rows']if r['native']!=native]==oldcensus['rows']and len(newcensus['rows'])==len(oldcensus['rows'])+1,'OLD_ROWS_PRESERVED')
  complete=json.loads(g.checked(carrier['input_complete']));carrier_controls=complete['controls']+[carrier['input_complete'],calendar,adoptref,g.pin(REVIEW/f'BINDING_{bucket}.json'),binding['candidate_census'],g.pin(basepath)]
  commits=[]
  for part in carrier['parts']:
   ref=g.pin(Path(part['path']).with_suffix('.commit.json'));commit=json.loads(g.checked(ref));g.need(commit['facts']==part and commit['run_id']==index['run_id']and commit['typed_roundtrip']and commit['one_row_group_per_native'],'ORIGINAL_D74_FRAME_COMMIT');commits.append(ref)
  carrier_controls+=commits
  for ref in carrier_controls:keep(ref)
  carrier.update(census=binding['candidate_census'],calendar=calendar,input_controls=carrier_controls,original_inventory=g.pin(basepath),census_axis_adoption=adoptref,scope_restriction=dict(bucket=bucket,years=list(map(str,range(2010,2024))),added_axis_native=native,must_not_be_target=True),quote_payload_reads_this_stage=0,quote_content_rechecked_this_stage=False)
  carrierrefs[bucket]=g.save(HERE/f'CARRIER_{bucket}.json',carrier)
 (HERE/'CATALOG.json').write_bytes((GOAL/'technical_generic_scope_execution_v2/CATALOG.json').read_bytes());jobs=[]
 for year in map(str,range(2010,2024)):
  for bucket,native in[(27,641563),(30,641950)]:
   adopted=byadopt[bucket,year];scope=json.loads(g.checked(adopted['scope']));g.need(scope['status']=='CENSUS_AXIS_ADAPTER_REQUIRED'and not scope['applicable_namespace2_records']and native not in{r['native']for r in scope['jobs']},'ONLY_OLDYEAR_NO_TARGET')
   g.need(adopted['eligible_target_rows']==0 and adopted['original_known_absence_verified']and adopted['census_old_rows_preserved']and adopted['prespecified']==scope['prespecified'],'ROOT_TARGET_AND_SAMPLE_BINDING')
   keep(scope['qualification_index']);keep(scope['qualification_array']);keep(scope['prespecified']);keep(adopted['scope']);keep(carrierrefs[bucket])
   metadata=HERE/'metadata'/str(bucket)/year;metadata.mkdir(parents=True)
   scope.update(status='READY_METADATA_ONLY',carrier=carrierrefs[bucket],issues=[],census_axis_adoption=adoptref,old_inventory_scope=adopted['scope'],original_prespecified_unchanged=True,runtime_ready=False,formal_increment=0)
   sr=g.save(metadata/'SCOPE.json',scope);jobs.append(dict(bucket=bucket,year=year,inventory_scope=sr,carrier_binding=carrierrefs[bucket],keys=scope['keys'],natives=scope['qualified_natives'],sample_cases=json.loads(g.checked(scope['prespecified']))['sample_cases'],write_path=str(HERE/'scopes'/f'bucket_{bucket}'/year),registered=False));keep(sr)
 g.need(len(jobs)==28 and sum(j['keys']for j in jobs)==86742000,'EXACT_28_SCOPE_TOTAL')
 original=json.loads((GOAL/'technical_generic_scope_execution_v2/PLAN.json').read_bytes());eight=json.loads((GOAL/'technical_bucket08_scope_binding_v1/PLAN.json').read_bytes());axis={(r['bucket'],r['year'])for r in jobs};g.need(not(axis&{(r['bucket'],r['year'])for r in original['scopes']+eight['scopes']}),'DISJOINT960_AND8')
 g.save(HERE/'PLAN.json',dict(status='INCREMENTAL28_ADOPTED_CENSUS_BINDINGS_NOT_PRODUCTION',scopes=jobs,scope_count=28,keys=86742000,sample_cases=sum(j['sample_cases']for j in jobs),shared_executor_release=g.pin(GOAL/'technical_generic_scope_execution_v2/RELEASE.json'),census_axis_adoption=adoptref,disjoint_from960=True,disjoint_from8=True,explicit_excluded_years=['2024','2025'],bulk_execution_command_available=False,quote_reads=0,oracle_calls=0,production_calls=0,formal_increment=0))
 dependencies=json.loads((GOAL/'technical_generic_scope_execution_v2/DEPENDENCIES.json').read_bytes());refs={r['path']:r for r in dependencies['pins']};refs.update(controls)
 for path in[HERE/'generic.py',HERE/'recover.py',HERE/'run.py',GOAL/'technical_generic_scope_execution_v2/generic.py',GOAL/'technical_generic_scope_execution_v2/recover.py',GOAL/'technical_generic_scope_execution_v2/run.py']:
  r=g.pin(path);refs[r['path']]=r
 g.save(HERE/'DEPENDENCIES.json',dict(status='SHARED_V2_AND_ROOT28_CENSUS_ADOPTION_BOUND',pins=sorted(refs.values(),key=lambda r:r['path']),quote_reads=0,formal_increment=0))
 print(json.dumps(dict(scopes=28,keys=86742000,quote_reads=0,oracle_calls=0,production_calls=0)))
if __name__=='__main__':main()
