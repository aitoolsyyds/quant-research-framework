"""Bind the original predeclared sample axes to the verified missing carrier frames."""
from pathlib import Path
import json,copy,ast,sys,datetime
import mixed_reader as mixed
HERE=Path(__file__).resolve().parent;BASE=HERE.parents[1];PIPE=BASE/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'month61_autonomous_v1'))
from controls import module,read,B101,bound

def save(path,value):
 raw=(json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n').encode()
 with path.open('xb') as f:f.write(raw)
 return mixed.pin(path)
def main():
 inventory=bound(mixed.pin(PIPE/'month61_autonomous_v1/inventory_v2.json'));schedule=bound(inventory['a97_schedule']);oracle=module('_mixed_original_scope',B101/'adapter.py',read(B101/'adapter.py')[0])
 raw=(B101/'adapter.py').read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='project_bucket');fn=ast.get_source_segment(raw,node)
 changes={"need(not blocked,'OVERLAY_INPUT_PENDING_SEPARATE_ADOPTED_DUAL_NAMESPACE:'+str(blocked))":"need(set(blocked)<=EXACT_MIXED_FOUR,'EXACT_MIXED_FOUR_ONLY')", "need(not y['overlay_cases'],'ORDINARY_YEAR_OVERLAY_KEYS_NOT_ADMITTED')":"need(all(set(v)<={SPECIAL} for v in y['overlay_cases'].values()),'EXACT_SPECIAL_NATIVE_SEATS')"}
 for old,new in changes.items():assert fn.count(old)==1;fn=fn.replace(old,new)
 results=[]
 for bucket in [27,30]:
  home=HERE/f'oracle_bucket_{bucket:02d}_v3';home.mkdir(exist_ok=False)
  row=copy.deepcopy(next(r for r in schedule['buckets'] if r['bucket']==bucket));source_ref=row['readset'];plan=copy.deepcopy(bound(source_ref));source_index_ref=plan['input_index'];index=copy.deepcopy(bound(source_index_ref))
  extra,side,_,overlay_ref=mixed.overlay_controls(bucket);special=next(iter(side['observations']));part=extra['source_groups'][0]['facts'];window=side['observations'][special]['windows'][0]
  assert special not in index['observations'];index['observations'].update(side['observations']);index['source_carriers'].update(side['source_carriers'])
  index['natives_without_observations']=[n for n in index['natives_without_observations'] if str(n) not in side['observations']]
  assert not set(map(str,index['natives_without_observations'])) & set(index['observations'])
  index_ref=save(home/'mixed_input_index.json',index);plan['input_index']=index_ref
  q=plan['base_readset'];ordinal=len(q['parts']);q['parts'].append(part);frame=[int(special),ordinal,0,window['rows'],window['day_start'],window['day_end'],window['hash']]
  frame_ordinal=len(q['production_union_frames']);q['production_union_frames'].append(frame);q['oracle_frame_ordinals'].append(frame_ordinal);q['oracle_rows_preclip']+=window['rows'];q['oracle_native_caps'][special]='2025-12-31';row['oracle_frames']+=1;row['oracle_rows_preclip']+=window['rows']
  for year in plan['years']:
   if year['year'] not in [2024,2025]:continue
   for period,ids in year['overlay_cases'].items():
    slot=year['picks'][period];existing={v['native'] for v in [slot['control'],slot['stress'],*slot['additional']] if v is not None}
    assert set(ids)=={int(special)} and not existing&set(ids)
    for native in ids:
     start=window['day_start'];endpoint=slot['observation_endpoint'];assert start<=endpoint
     seat=dict(native=native,period_id=period,earliest_observation_in_prefix=start,elapsed_calendar_span_days=(datetime.date.fromisoformat(endpoint)-datetime.date.fromisoformat(start)).days,endpoint_evidence='VERIFIED_A68_CONDITIONAL_INPUT_SCOPE',transition=False)
     slot['additional'].append(seat);year['selected_native_caps'][special]=max(year['selected_native_caps'].get(special,''),endpoint)
  plan['mixed_lineage']=dict(original_readset=source_ref,original_input_index=source_index_ref,prepared_overlay=overlay_ref,full_input_readback=mixed.pin(HERE/'MIXED_READER_FULL_INPUT_READBACK_v2.json'))
  derived=save(home/'mixed_source_readset.json',plan);row['readset']=derived
  namespace=vars(oracle)|dict(EXACT_MIXED_FOUR={(27,2024),(27,2025),(30,2024),(30,2025)},SPECIAL=int(special));exec(compile(fn,str(B101/'adapter.py')+':exact_carrier_adaptation_only','exec'),namespace)
  key_wire=lambda v:json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
  scope=namespace['project_bucket'](plan,bucket,[2024,2025],row,schedule['source_ids'],index,key_wire)
  for year in [2024,2025]:
   authority=next(r for r in inventory['rows'] if (r['bucket'],r['year'])==(bucket,year));actual=scope['years'][str(year)]
   assert (actual['full_keys'],actual['full_key_sha256'],actual['sample_keys'],actual['sample_key_sha256'])==(authority['keys'],authority['full_key_sha256'],authority['source_expectation_keys'],authority['source_expectation_keys_sha256'])
  scope.update(status='MIXED_PREQUOTE_SCOPE_LOCKED_NOT_EXPECTATIONS_COMPUTED',base_input_manifest=plan['base_input_manifest'],prepared_overlay=overlay_ref,original_readset=source_ref,original_input_index=source_index_ref,input_acceptance_scope='MIXED_INPUT_READER_FULL_SCOPE_ONLY_NO_FORMULAS',input_acceptance=mixed.pin(HERE/'MIXED_READER_FULL_INPUT_READBACK_v2.json'),effects=False)
  scope_ref=save(home/'prespecified_scope.json',scope);results.append(dict(bucket=bucket,scope=scope_ref,full_keys=scope['full_structure_keys'],samples=scope['independent_samples'],expected_files=scope['expected_file_count'],expected_frames=scope['expected_frame_count']))
 assert sum(r['full_keys'] for r in results)==126331 and sum(r['samples'] for r in results)==8174
 report=dict(status='ALL4_ORIGINAL_FULL_AND_SAMPLE_KEY_HASHES_UNCHANGED_MIXED_SCOPE_LOCKED',results=results,keys=126331,samples=8174,original_factor_formula_changes=False,raw_source_opens=0,numerical_expectations_computed=False,effects=False)
 save(HERE/'ORACLE_SCOPE_READY_v3.json',report);print(json.dumps(report,ensure_ascii=False))
if __name__=='__main__':main()
