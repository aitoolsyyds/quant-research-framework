"""Strict namespace2 admission into the SAME original Scope class; no numeric code."""
from copy import deepcopy
from datetime import date
from pathlib import Path
import json
import sys
NUMERIC_PROFILE='PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE'
def need(ok,label):
 if not ok:raise ValueError(label)
def bind_scope(candidate,context,request,targets):
 c=sys.modules['context'];req=deepcopy(request);days=deepcopy(targets);native=context.validate_request(req)
 need(type(context)is c.Context and context.origin=='REAL','EXACT_ADOPTED_REAL_CONTEXT')
 need(set(days)=={native}and type(native)is int and native in c.ALLOWED,'EXACT_NS2_SINGLE_NATIVE_TARGET')
 ds=days[native];need(ds and ds==sorted(set(ds))and all(type(x)is str and x.startswith(req['year']+'-')for x in ds),'FROZEN_NS2_DAY_AXIS')
 need(req['year']in['2024','2025']and req['bucket']==native%64 and req['bucket']in[27,30]and req['sources']==265 and req['components']==316 and req['component_keys']==316*len(ds)and req['mode']=='prepared_real'and req['stage']=='calculation_correctness_only'and req['efficacy_authorized']is False,'EXACT_ADOPTED_NS2_REQUEST_DOMAIN')
 need(c.digest({str(native):ds})==req['target_sha256'],'EXACT_FROZEN_TARGET_SHA')
 need(req['production_profile']==NUMERIC_PROFILE and req['snapshot']==f"B54_REAL_NS2_ADOPTED_{req['bucket']}_{req['year']}",'EXACT_REAL_NS2_NUMERIC_REQUEST_PROFILE')
 index=json.loads(c.checked(req['native_index']).read_bytes());need(not index['blocking_input_issues']and not index['native_coverage_unresolved']and not index['duplicate_native_date_rows'],'CLOSED_NATIVE_INDEX')
 indexed=index['observations'].get(str(native));need(indexed is not None and native not in index['natives_without_observations'],'EXACT_OBSERVED_NS2_INDEX')
 # Full physical-frame proof is computed at requested final endpoint. Clipping only
 # projects this vector by day_start; it does NOT claim a clipped-frame reread/hash.
 full=[w for w in indexed['windows']if w['day_start']<=ds[-1]]
 need(full and len({(w['path'],w['cache_row_group'])for w in full})==len(full)and all(w['path']in{r['path']for r in req['parts']}for w in full),'EXACT_FULL_FRAME_VECTOR')
 prov=dict(origin='REAL',snapshot=req['snapshot'],calendar_id='B54_REAL_CAL_'+req['calendar']['sha256'],open_projection_sha=req['native_index']['sha256'],base_supply_sha=req['input_manifest_sha256'])
 def endpoint_scope(api,boundary,provenance,numerical_profile):
  context.validate_request(req);b=boundary
  need(type(b)is c.NS2Boundary and b.namespace==2 and b.native_id==native and b.origin==api.origin=='REAL','EXACT_NS2_TYPED_SCOPE_BOUNDARY')
  need(numerical_profile==NUMERIC_PROFILE and provenance==prov,'EXACT_NS2_PROVENANCE_NUMERIC_PROFILE')
  need(b.profile==b.status==c.PROFILE and b.source_role_audit_sha256==context.source_role_sha and b.source_input_acceptance_sha256==context.acceptance_ref['sha256'],'EXACT_NS2_INPUT_PROFILE_ROLE')
  need(b.input_complete_sha256==context.acceptance_ref['sha256']and b.native_index_sha256==req['native_index']['sha256']and b.qualification_target_sha256==req['target_sha256'],'EXACT_NS2_SCOPE_INPUT_TARGET_PINS')
  need(b.reference==f'{c.PROFILE}:{context.acceptance_ref["sha256"]}:{native}'and b.calendar_start=='1997-12-31'and b.coverage_start==context.first[native]and b.coverage_end in ds and b.seed_boundary_is_ipo is False and b.earlier_history_scope=='PRE_SNAPSHOT_HISTORY_NOT_VERIFIED','EXACT_NS2_CALENDAR_COMMON_SCOPE')
  expected_first=context.first[native]if context.first[native]<=b.coverage_end else None
  need(b.earliest_observed_date==expected_first and b.first_common_physical_identity==(context.rows[native,expected_first]['locator']if expected_first else None),'EXACT_NS2_FIRST_COMMON_IDENTITY')
  expected=[w for w in full if w['day_start']<=b.coverage_end]
  need(b.verified_frame_set_sha256==c.digest(expected),'EXACT_FULL_FRAME_PROOF_CLIP_PROJECTION')
  # The packet uses api.mod.digest; never substitute a separately implemented digest.
  return candidate.Scope(native,2,api.origin,provenance['snapshot']+'_'+api.mod.digest(provenance),provenance['calendar_id'],'close',numerical_profile)
 return endpoint_scope
