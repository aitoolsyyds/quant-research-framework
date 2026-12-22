"""Only metadata plan and source-commit pins; no Parquet opens, oracle or production."""
from pathlib import Path
import json
import generic as g
HERE=g.HERE

def main():
 g.need(not (HERE/'RELEASE.json').exists(),'FROZEN_NO_REGENERATION');dispatch=json.loads((g.INVENTORY/'DISPATCH.json').read_bytes());selected=[x for x in dispatch['scopes'] if x['status']=='READY_METADATA_ONLY'];g.need(len(selected)==960 and {x['bucket'] for x in selected}==set(range(64))-{8,27,30,44},'EXACT960_SCOPE_SET');bindings={};controls=[]
 for bucket in sorted({x['bucket'] for x in selected}):
  carrier=json.loads((g.INVENTORY/f'CARRIER_{bucket:02d}.json').read_bytes());complete=json.loads(g.checked(carrier['input_complete']));index=json.loads(g.checked(carrier['native_index']));commits=[]
  for part in carrier['parts']:
   cp=Path(part['path']).with_suffix('.commit.json');ref=g.pin(cp);commit=json.loads(g.checked(ref));g.need(commit['facts']==part and commit['one_row_group_per_native'] is True and commit['typed_roundtrip'] is True and commit['run_id']==index['run_id'] and commit['rows']==sum(x['rows'] for x in commit['records'].values()),'ORIGINAL_D77_COMMIT_METADATA');commits.append(ref)
  calendar=json.loads((g.INVENTORY/'SUMMARY.json').read_bytes())['calendar'];inputcontrols=complete['controls']+[carrier['input_complete'],calendar,*commits];unique={x['path']:x for x in inputcontrols};carrier.update(calendar=calendar,input_controls=list(unique.values()),commit_content_metadata_checked=True,quote_content_checked=False)
  ref=g.save(HERE/f'CARRIER_{bucket:02d}.json',carrier);bindings[bucket]=ref;controls.extend(list(unique.values()))
 jobs=[]
 for item in selected:
  jobs.append(dict(bucket=item['bucket'],year=item['year'],inventory_scope=item['scope'],carrier_binding=bindings[item['bucket']],keys=item['keys'],natives=item['natives'],sample_cases=item['sample_cases'],write_path=str(HERE/'scopes'/f"bucket_{item['bucket']:02d}"/item['year']),ready_metadata_only=True,registered=False))
 g.save(HERE/'PLAN.json',dict(status='960_PRESET_SCOPE_OWNERSHIP_PLAN_NOT_EXECUTION',scopes=jobs,scope_count=960,keys=sum(x['keys'] for x in jobs),excluded_buckets=[8,27,30,44],excluded_reason='44 has existing owner;8 missing clock metadata;27/30 census/ns2 adapter gaps',inventory_release=g.pin(g.INVENTORY/'RELEASE.json'),source_expected=g.pin(g.SOURCE/'expected.py'),source_adapter=g.pin(g.SOURCE/'adapter.py'),default_smoke=dict(bucket=0,year='2010'),bulk_execution_command_available=False,efficacy_authorized=False,effects=False))
 dependencies={}
 for releasefile in ['EXPECTED_RELEASE.json']:
  for ref in json.loads((g.SOURCE/releasefile).read_bytes())['pins']:
   if not Path(ref['path']).is_relative_to(g.SOURCE):dependencies[ref['path']]=ref
 for ref in controls:dependencies[ref['path']]=ref
 for p in [g.SOURCE/'expected.py',g.SOURCE/'adapter.py',HERE/'generic.py',HERE/'recover.py',HERE/'run.py',g.GOAL/'fiscal_partial_recovery/supervise.py']:
  ref=g.pin(p);dependencies[ref['path']]=ref
 # Original producer dependency closure from frozen 2011 release; exclude its per-scope artifacts/launches.
 prod=json.loads((g.GOAL/'technical2011_bucket44_v1/PRODUCTION_RELEASE.json').read_bytes())
 for ref in prod['pins']:
  p=Path(ref['path'])
  if p.suffix=='.py' and '/technical2011_' not in str(p):dependencies[ref['path']]=ref
 g.save(HERE/'DEPENDENCIES.json',dict(status='FROZEN_CODE_AND_SHARED_METADATA_NO_QUOTE_PINS_READ',pins=sorted(dependencies.values(),key=lambda x:x['path']),quote_body_reads=0,effects=False));print(json.dumps(dict(scopes=len(jobs),keys=sum(x['keys'] for x in jobs),carriers=len(bindings),source_commits=sum(len(json.loads(Path(x['path']).read_bytes())['parts']) for x in bindings.values()),quote_payload_reads=0)))
if __name__=='__main__':main()
