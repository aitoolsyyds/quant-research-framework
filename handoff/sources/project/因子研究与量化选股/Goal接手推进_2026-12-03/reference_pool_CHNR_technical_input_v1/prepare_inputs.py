"""Metadata-only projection over existing D74 native frames; no copied price body."""
import copy,gzip
from source_controls import *

def main():
 ctx=setup();plans,apps=schedules(ctx);binding=input_binding(ctx);save(H/'INPUT_BINDING.json',binding);br=pin(H/'INPUT_BINDING.json')
 with ExitStack()as stack:
  reader=frame_reader(ctx,ctx['oldidx'],stack);rows=reader.native(NATIVE,'2025-12-31');assert len(rows)==7044 and reader.used=={(w['path'],w['cache_row_group'])for w in ctx['oldidx']['observations'][str(NATIVE)]['windows']}
  assert rows[0]['date']==date(1997,12,31)and rows[-1]['date']==date(2025,12,31)and all(r['native_security_id']==NATIVE for r in rows)
  windows=list(window_rows(rows,apps));assert len(windows)==4024
  with gzip.open(H/'PREFIX_WINDOWS.jsonl.gz','xt',encoding='utf-8')as f:
   for w in windows:f.write(json.dumps(w,ensure_ascii=False,allow_nan=False)+'\n')
 old=ctx['oldidx'];record=copy.deepcopy(old['observations'][str(NATIVE)]);record.update(original_ever_nasdaq_candidate=False,ever_nasdaq_candidate=True,qualified_emitter_evidence=ctx['root']['ready'])
 index=dict(run_id='CHNR_INPUT_'+binding['source_fingerprint'][:16],observations={str(NATIVE):record},provider_only_observations={},source_carriers=old['source_carriers'],accepted_range=old['accepted_range'],native_reference_only=[],natives_without_observations=[],native_coverage_unresolved=[],base_clock_inconsistency_rows=0,unknown_assumed_clocks=sum(r['assumed_available_at']is None for r in rows),duplicate_native_date_rows=0,blocking_input_issues=True,qa_status='PENDING_INDEPENDENT_SELECTED_NATIVE_SOURCE_QA',provider_reference_domain='ONE_NATIVE_EXISTING_NS1_OBSERVATIONS_NOT_FULL_MARKET',input_version=VERSION,input_binding=br,source_fingerprint=binding['source_fingerprint'],original_native_index=ctx['carrier']['native_index'],original_cached_role='REFERENCE_ONLY_UNDER_ORIGINAL_QUALIFICATION',factor_execution_allowed=False)
 save(H/'NATIVE_INDEX_CANDIDATE.json',index);save(H/'TARGET_SCHEDULES.json',dict(input_version=VERSION,native=NATIVE,years=plans,target_dates=4024,component_keys=1271584,qualification_ready=ctx['root']['ready'],qualification_binding=ctx['qready']['binding'],input_binding=br,factor_execution_allowed=False))
 save(H/'PREPARED.json',dict(status='EXISTING_FRAME_NATIVE_PROJECTION_PENDING_SOURCE_QA',input_binding=br,native_index=pin(H/'NATIVE_INDEX_CANDIDATE.json'),targets=pin(H/'TARGET_SCHEDULES.json'),prefix_windows=pin(H/'PREFIX_WINDOWS.jsonl.gz'),parts=ctx['carrier']['parts'],observed_rows=len(rows),pre2010_observed_rows=sum(r['date']<date(2010,1,1)for r in rows),source_first=str(rows[0]['date']),source_last=str(rows[-1]['date']),old_frame_pointers_read=len(reader.used),new_quote_data_bytes_written=0,original_source_modified=False,factor_computations=0,formal_credit=0));print('PASS originalFrames7044rows/3020warmup/4024targets;no price body copied')
if __name__=='__main__':main()
