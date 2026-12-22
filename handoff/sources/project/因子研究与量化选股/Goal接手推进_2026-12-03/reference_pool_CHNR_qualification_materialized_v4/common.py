"""Inputs and sparse-patch boundary for isolated complete qualification arrays."""
from pathlib import Path
import importlib.util,sys,json,hashlib,gzip
import numpy as np
H=Path(__file__).resolve().parent;G=H.parent
V3=G/'reference_pool_CHNR_type_candidate_v3';spec=importlib.util.spec_from_file_location('_chnr_v3_exact_sourcecheck',V3/'verify.py');V=importlib.util.module_from_spec(spec);spec.loader.exec_module(V);A=V.A;B=A.B
VERSION='XNAS_COMMON_NATIVE_V2_1_CHNR_TYPE20040130_20260102_MATERIALIZED_CANDIDATE_V4'
TASK='chnr.complete.qualification.materialization.v4'
pin,doc,checked=A.pin,A.doc,A.checked

def save(path,data):A.save(path,data)
def digest(data):return hashlib.sha256(json.dumps(data,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
def dates_hash(dates):return hashlib.sha256(json.dumps(dates,separators=(',',':')).encode()).hexdigest()

def inputs():
 manifest=doc(H/'INPUT_PINS.json')
 for ref in manifest['pins']:checked(ref)
 root=doc(checked(manifest['root_adoption']))
 assert root['status']=='ROOT_CHNR_TYPE_DELTA_ACCEPTED_FOR_ISOLATED_FULL_QUALIFICATION_MATERIALIZATION_ONLY'and root['native']==119247 and root['interval']==['2004-01-30','2026-01-02']and root['exact_native_argv_bound']is True
 for item in root['native_phase_proofs']:
  launch=doc(checked(item['launch']));exit=doc(checked(item['exit']));assert exit['source']=='OWN_SUBPROCESS_WAIT'and exit['native_exit']==0 and exit['reason']is None and launch['pid']==exit['pid']and launch['identity']==exit['identity']
  launchpath=Path(item['launch']['path']);assert launch['argv'][-3:]==[str(launchpath.parents[2]/'recover.py'),item['phase'],launchpath.parent.name]
 ready,allow=V.pin_registry();expected,sources=V.expected_metadata(allow);record=doc(checked(root['v3_ready']));assert record['integer_patches']==root['integer_patches']
 patches={};groups={path:[]for path in sources}
 with gzip.open(checked(root['integer_patches']),'rt')as f:
  for line in f:
   p=json.loads(line);key=(p['role'],p['key']);assert key in expected and key not in patches;e=expected[key]
   assert p['date_key']==e['node']['date_key']and p['source_raster']==e['raster']and p['source_index']==e['row']and p['source_native_column']==e['column']and p['enum_source']==e['enum_source']
   assert type(p['old_state_code'])is type(p['new_state_code'])is type(p['old_reason_code'])is type(p['new_reason_code'])is int
   assert p['old_state_code']==2 and p['new_state_code']==1 and p['old_reason_code']==e['enum'][p['old_reason']]and p['new_reason_code']==e['enum'][p['new_reason']]
   patches[key]=p;groups[e['raster']['path']].append(p)
 assert set(patches)==set(expected)
 return dict(manifest=manifest,root=root,ready=ready,allow=allow,expected=expected,sources=sources,patches=patches,groups=groups)

def binding_payload(ctx):
 hand=doc(A.HANDOFF);return dict(qualification_version=VERSION,original_domain='XNAS_COMMON_NATIVE_V2_1',original_source_pins=ctx['ready']['source'],original_rules={k:hand['d65_future_prepared_inputs'][k]for k in ['engine','predicate','canonical_v2_1','calendar','compressed_prepared_intervals']},original_D65_qualification=pin(A.D65/'qualification.py'),original_monthly_ready=pin(A.Q/'READY.json'),original_daily_scopes=[pin(G/'technical_full_history_scope_v1'/f'{y}.json')for y in range(2010,2026)],accepted_type_evidence=ctx['root']['source_fact_adoption'],type_adapter=pin(A.H/'adapter.py'),type_adapter_code_release=pin(A.H/'CODE_RELEASE.json'),independent_v3_ready=ctx['root']['v3_ready'],independent_integer_patches=ctx['root']['integer_patches'],root_materialization_adoption=ctx['manifest']['root_adoption'],materializer_code_release=pin(H/'CODE_RELEASE.json'),conditional_snapshot_policy_retained=True,strict_historical_PIT=False,retained_array_completion=ctx['manifest']['retained_arrays'])

def apply_arrays(old,patches,col):
 assert old['state'].dtype==old['reason'].dtype==np.dtype('uint8')and old['state'].shape==old['reason'].shape and old['state'].ndim==2 and old['state'].shape[1]==21052
 new={k:v.copy()for k,v in old.items()};seen=set()
 for p in patches:
  i=p['source_index'];assert type(i)is int and 0<=i<len(old['state'])and i not in seen and p['source_native_column']==col;seen.add(i)
  assert int(old['state'][i,col])==p['old_state_code']and int(old['reason'][i,col])==p['old_reason_code']
  new['state'][i,col]=p['new_state_code'];new['reason'][i,col]=p['new_reason_code']
 for k in old:
  if k in ['state','reason']:assert np.array_equal(old[k][:,:col],new[k][:,:col])and np.array_equal(old[k][:,col+1:],new[k][:,col+1:])
  else:assert np.array_equal(old[k],new[k])
 return new

def census(state):return dict(EXCLUDED=int(np.count_nonzero(state==0)),ELIGIBLE=int(np.count_nonzero(state==1)),UNKNOWN=int(np.count_nonzero(state==2)))
def npz_write(path,arrays):
 # Retained bytes are reused only after every value equals original+verified
 # integer delta; this is validation and copying, never recompression.
 import shutil
 path=Path(path);registry=doc(checked(doc(H/'INPUT_PINS.json')['retained_arrays']));relative=str(path.relative_to(H));assert relative in registry['files']
 ref=registry['files'][relative]
 with np.load(checked(ref),allow_pickle=False)as retained:
  assert set(retained.files)==set(arrays)
  for key,expected in arrays.items():
   actual=retained[key];assert actual.shape==expected.shape and actual.dtype==expected.dtype and np.array_equal(actual,expected),('RETAINED_ARRAY_NOT_ORIGINAL_PLUS_INTEGER_PATCH',relative,key)
 with checked(ref).open('rb')as source,path.open('xb')as target:shutil.copyfileobj(source,target,1024*1024)
 actual=pin(path);assert actual['bytes']==ref['bytes']and actual['sha256']==ref['sha256'],'RETAINED_BYTES_CHANGED_WHILE_COPYING'


def guidance_record(dc,ic):
 assert type(dc['missing_planned_dates'])is list and dc['missing_planned_dates']==[],'GUIDANCE_MISSING_DATES_MUST_BE_EMPTY_LIST'
 assert dc['rows']==7272 and dc['planned_dates_with_source_rows']==dc['planned_observation_dates']==4024 and ic['index_observation']['observations']==7044
 reuse=G/'reference_pool_CHNR_input_reuse_census_v1'
 return dict(status='GUIDANCE_ONLY_NO_NEW_INPUT_PREPARE',daily=pin(reuse/'DAILY_IDENTITY_CENSUS.json'),d74=pin(reuse/'D74_NATIVE_INDEX_CENSUS.json'),daily_source_identity_rows=dc['rows'],observed_dates_covered=dc['planned_dates_with_source_rows'],d74_existing_observations_through2025=ic['index_observation']['observations'],source_values_clock_namespace_QA_adopted=False,rebuild_full_market_required=False,do_not_invent_noobs=True,formal_credit=0)

def guidance():
 reuse=G/'reference_pool_CHNR_input_reuse_census_v1'
 return guidance_record(doc(reuse/'DAILY_IDENTITY_CENSUS.json'),doc(reuse/'D74_NATIVE_INDEX_CENSUS.json'))
