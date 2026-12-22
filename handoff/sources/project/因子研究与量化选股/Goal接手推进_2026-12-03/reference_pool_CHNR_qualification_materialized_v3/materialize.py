"""Complete isolated arrays/indexes and target union; no factor/input rebuild."""
import copy,shutil,os
from collections import Counter
from common import *

def run():
 ctx=inputs();monthly=H/'monthly';daily=H/'daily';targets=H/'targets';monthly.mkdir();daily.mkdir();targets.mkdir()
 year_scopes={str(doc(G/'technical_full_history_scope_v1'/f'{y}.json')['qualification_array']['path']):doc(G/'technical_full_history_scope_v1'/f'{y}.json')for y in range(2010,2026)}
 original_ready=doc(A.Q/'READY.json');axis_original=pin(A.Q/'axis.npz');shutil.copyfile(checked(axis_original),monthly/'axis.npz')
 payload=binding_payload(ctx);binding=dict(payload=payload,source_fingerprint=digest(payload));save(H/'QUALIFICATION_BINDING.json',binding);binding_ref=pin(H/'QUALIFICATION_BINDING.json')
 newready=copy.deepcopy(original_ready);newready.update(axis=pin(monthly/'axis.npz'),original_ready=pin(A.Q/'READY.json'),original_producer_pid=original_ready['pid'],pid=os.getpid(),status='FULL_MATERIALIZED_QUALIFICATION_CANDIDATE_NOT_ACTIVE',qualification_version=VERSION,source_binding=binding_ref,source_fingerprint=binding['source_fingerprint'],real_factors=0,original_csv_rows_decoded=0,original_csv_bytes_may_be_hashed=True,source_qualification_rasters_opened=len(ctx['sources']))
 newready['base_source_reopens']=newready.pop('source_reopens')
 with np.load(monthly/'axis.npz',allow_pickle=False)as a:natives=a['native'].copy()
 index_by_native={int(n):i for i,n in enumerate(natives)};assert len(index_by_native)==21052
 registry={};monthly_cell_counts=Counter();daily_cell_counts=Counter()
 for path,s in sorted(ctx['sources'].items()):
  ref=s['ref'];patches=ctx['groups'][path];col=s['col'];assert int(natives[col])==119247
  with np.load(checked(ref),allow_pickle=False)as a:old={k:a[k].copy()for k in a.files}
  new=apply_arrays(old,patches,col)
  if s['kind']=='nodes':
   part=Path(path).parent.name;out=monthly/part;out.mkdir();npz_write(out/'raster.npz',new);original_commit=pin(Path(path).parent/'COMMIT.json');commit=doc(checked(original_commit))
   for key,v in newready['nodes'].items():
    if v['part']!=part:continue
    i=v['index'];assert str(new['keys'][i])==key;old_count=census(old['state'][i]);assert old_count==v['census'];count=census(new['state'][i]);v.update(original_census=old_count,census=count,qualification_version=VERSION,source_binding=binding_ref,source_fingerprint=binding['source_fingerprint']);monthly_cell_counts.update(count)
   save(out/'COMMIT.json',dict(keys=commit['keys'],raster=pin(out/'raster.npz'),reason_codes=commit['reason_codes'],original_commit=original_commit,original_raster=ref,qualification_version=VERSION,source_binding=binding_ref,source_fingerprint=binding['source_fingerprint']))
  else:
   scope=year_scopes[path];assert scope['qualification_array']==ref;year=scope['year'];idx=doc(checked(scope['qualification_index']));out=daily/str(year);out.mkdir();npz_write(out/'roster.npz',new)
   newidx=copy.deepcopy(idx);newidx.update(original_index=scope['qualification_index'],original_approval=idx['approval'],approval=dict(root_materialization_adoption=ctx['manifest']['root_adoption'],meaning='ISOLATED_MATERIALIZATION_ONLY_NOT_DEPLOYMENT'),original_origin=idx['origin'],origin='REAL_ORIGINAL_ARRAYS_PLUS_ROOT_VERIFIED_TYPE_DELTA_CANDIDATE',qualification_version=VERSION,source_binding=binding_ref,source_fingerprint=binding['source_fingerprint'])
   for i,d in enumerate(newidx['dates']):
    assert census(old['state'][i])==d['counts'];d['counts']=census(new['state'][i]);daily_cell_counts.update(d['counts'])
   save(out/'index.json',newidx);registry[str(year)]=dict(raster=pin(out/'roster.npz'),index=pin(out/'index.json'),original_scope=pin(G/'technical_full_history_scope_v1'/f'{year}.json'),observations=len(idx['appointments']),qualification_version=VERSION,source_binding=binding_ref,source_fingerprint=binding['source_fingerprint'])
   jobs=[copy.deepcopy(j)for j in scope['jobs']if j['native']%64==15];assert not any(j['native']==119247 for j in jobs);dates=[a['observation_session']for i,a in enumerate(idx['appointments'])if int(new['state'][i,col])==1];assert len(dates)==len(idx['appointments'])
   template=scope['jobs'][0]['date_projection'];jobs.append(dict(native=119247,observations=len(dates),component_keys=316*len(dates),observation_dates_sha256=dates_hash(dates),date_projection=template));jobs.sort(key=lambda j:index_by_native[j['native']])
   save(targets/f'daily_bucket15_{year}.json',dict(status='NEW_TARGET_SET_ONLY_NOT_EXECUTION_RELEASE',bucket=15,year=str(year),jobs=jobs,original_year_scope=pin(G/'technical_full_history_scope_v1'/f'{year}.json'),qualification_array=registry[str(year)]['raster'],qualification_index=registry[str(year)]['index'],qualification_version=VERSION,source_binding=binding_ref,execution_registered=False,independent_samples_frozen=False,price_input_qa_complete=False,efficacy_authorized=False))
  del old,new
 save(monthly/'READY.json',newready);save(daily/'READY.json',dict(status='16YEAR_FULL_DAILY_CANDIDATE_NOT_ACTIVE',years=registry,qualification_version=VERSION,source_binding=binding_ref,source_fingerprint=binding['source_fingerprint'],domain='XNAS_COMMON_NATIVE_V2_1',original_clock_and_domain_semantics_unchanged=True,type_evidence_adapter_applied=True,formal_credit=0))
 monthrows=[];old_months=0
 for bucket in range(64):
  original=pin(G/'momvol_own_filter_v2'/f'SCOPE_{bucket:02d}.json');scope=doc(checked(original));assert scope['bucket']==bucket and all(int(n)%64==bucket for n in scope['targets']);old_months+=scope['target_keys']
  if bucket==15:
   assert '119247'not in scope['targets'];newtargets=copy.deepcopy(scope['targets']);newtargets['119247']=[k.split(':')[1][:4]+'-'+k.split(':')[1][4:]for k in sorted(newready['nodes'])if k.startswith('DELAYED:')];assert len(newtargets['119247'])==192
   pairs=sorted((int(n),m)for n,months in newtargets.items()for m in months);file=targets/'monthly_bucket15.json';save(file,dict(status='NEW_TARGET_SET_ONLY_NOT_EXECUTION_RELEASE',bucket=15,targets=newtargets,target_keys=len(pairs),target_sha256=digest(pairs),target_digest_policy='SHA256 sorted canonical JSON numeric-native/month pairs',original_scope=original,qualification_ready=pin(monthly/'READY.json'),qualification_version=VERSION,source_binding=binding_ref,input_prepare_complete=False,formal_credit=0));monthrows.append(dict(bucket=bucket,mode='CHNR_UNION_TARGET_SET',scope=pin(file),keys=len(pairs),added_keys=192))
  else:monthrows.append(dict(bucket=bucket,mode='REFERENCE_OLD_IMMUTABLE_TARGET_SCOPE',scope=original,keys=scope['target_keys'],added_keys=0))
 assert old_months==489677 and sum(r['keys']for r in monthrows)==489869
 oldfull=doc(G/'technical_full_history_scope_v1/BUCKET_YEAR_SCOPE.json');rows=[]
 for oldrow in oldfull['rows']:
  row=copy.deepcopy(oldrow);row.update(target_role='TARGET_SET_METADATA_ONLY_NOT_EXECUTION_OR_VALUE_REUSE',original_target_scope_preserved=True)
  if row['bucket']==15:
   file=targets/f"daily_bucket15_{row['year']}.json";jobs=doc(file)['jobs'];row.update(mode='CHNR_UNION_TARGET_SET',original_bucketyear_record=oldrow,target_scope=pin(file),native_years=len(jobs),keys=sum(j['component_keys']for j in jobs),added_native_years=1)
  else:row.update(mode='REFERENCE_OLD_IMMUTABLE_YEAR_SCOPE_WITH_ORIGINAL_BUCKET_SELECTOR',original_bucketyear_record=oldrow,added_native_years=0)
  row['new_dispatch_allowed']=False;rows.append(row)
 save(H/'TARGET_UNION.json',dict(status='ISOLATED_TARGET_UNION_METADATA_NO_FORMAL_DENOMINATOR_CHANGE',qualification_version=VERSION,source_binding=binding_ref,monthly_ready=pin(monthly/'READY.json'),daily_ready=pin(daily/'READY.json'),monthly_bucket_targets=monthrows,monthly_original_keys=489677,monthly_candidate_keys=489869,daily_bucketyear_targets=rows,technical_original_component_keys=oldfull['keys'],technical_candidate_component_keys=sum(r['keys']for r in rows),other_component_axes=doc(A.G/'reference_pool_CHNR_type_candidate_v3/NEW_SCOPE_DEPENDENCIES.json')['component_key_axes'],pool_leaf_dependency_reuse='PENDING_DEPENDENCY_SPECIFIC_REVIEW_NO_VALUE_INHERITANCE',factor_runs=0,formal_credit=0))
 reuse=G/'reference_pool_CHNR_input_reuse_census_v1';dc=doc(reuse/'DAILY_IDENTITY_CENSUS.json');ic=doc(reuse/'D74_NATIVE_INDEX_CENSUS.json');assert dc['rows']==7272 and dc['planned_dates_with_source_rows']==dc['planned_observation_dates']==4024 and type(dc['missing_planned_dates'])is list and dc['missing_planned_dates']==[] and ic['index_observation']['observations']==7044;save(H/'NEXT_INPUT_REUSE.json',dict(status='GUIDANCE_ONLY_NO_NEW_INPUT_PREPARE',daily=pin(reuse/'DAILY_IDENTITY_CENSUS.json'),d74=pin(reuse/'D74_NATIVE_INDEX_CENSUS.json'),daily_source_identity_rows=7272,observed_dates_covered=4024,d74_existing_observations_through2025=7044,source_values_clock_namespace_QA_adopted=False,rebuild_full_market_required=False,do_not_invent_noobs=True,formal_credit=0))
 save(H/'MATERIALIZED_READY.json',dict(status='COMPLETE_ISOLATED_QUALIFICATION_AND_TARGET_METADATA_WAIT_INDEPENDENT_CHECK',monthly=pin(monthly/'READY.json'),daily=pin(daily/'READY.json'),binding=pin(H/'QUALIFICATION_BINDING.json'),target_union=pin(H/'TARGET_UNION.json'),monthly_nodes=456,daily_years=16,daily_observations=4024,monthly_cell_census=dict(monthly_cell_counts),daily_cell_census=dict(daily_cell_counts),old_sources_modified=False,pointers_switched=False,formal_credit=0));print('PASS complete monthly456/daily16 arrays and isolated bucket15 target union')
if __name__=='__main__':run()
