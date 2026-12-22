"""Future ROOT-supervised post-prepare QA; no production arithmetic or archive reads.
Native launch/exit paths are explicit arguments; metadata/preflight does not execute this.
"""
from pathlib import Path
import json,sys
import numpy as np
import supplement as s

def verify(launch_ref,exit_ref):
 plan=s.context();request=json.loads(s.checked(plan['request']).read_bytes());old=json.loads(s.checked(plan['old_capsule']).read_bytes());cap=json.loads((s.HERE/'shared_market/INPUT_READY.json').read_bytes());w=json.loads((s.HERE/'SUPPLEMENT_WITNESS.json').read_bytes());launch=json.loads(s.checked(launch_ref).read_bytes());exit=json.loads(s.checked(exit_ref).read_bytes())
 s.need(exit['native_exit']==0 and exit['reason'] is None and exit['pid']==launch['pid'] and exit['peak_sampled_rss']<=1<<30,'REAL_PREPARE_NATIVE_SUCCESS_AND_BUDGET')
 s.need(cap['request']==plan['request'] and cap['model']==request['input'] and cap['origin']=='REAL' and cap['actual_published_at'] is cap['actual_available_at'] is None,'NEW_REQUEST_BASE_CLOCK_BINDING')
 s.need(cap['shape']==[2758,503,5] and cap['native_columns']==old['native_columns']+[s.AXIS_COLUMN] and cap['read_ledger']==old['read_ledger'],'APPEND_ROW_AND_OLD_LEDGER_UNCHANGED')
 stage=cap['supplement_read_stages'];s.need(len(stage)==1 and stage[0]['additional_cache_container_reads']==plan['additional_parts'] and stage[0]['additional_container_count']==11 and stage[0]['repeated_container_reads_disclosed'],'SEPARATE11_REPEATED_CONTAINER_READS')
 s.need(w['input_capsule']==s.pin(s.HERE/'shared_market/INPUT_READY.json') and w['additional_reads']==plan['additional_parts'] and w['old_read_ledger']==old['read_ledger'] and w['total_historical_container_read_events']==742,'SUPPLEMENT_WITNESS_BINDING')
 newfiles={Path(x['path']).stem:x for x in cap['files']};oldfiles={Path(x['path']).stem:x for x in old['files']};arrays={}
 for name in newfiles:
  a=np.load(s.checked(newfiles[name]),mmap_mode='r',allow_pickle=False);b=np.load(s.checked(oldfiles[name]),mmap_mode='r',allow_pickle=False);s.need(a.shape==(2758,*b.shape[1:]) and a.dtype==b.dtype,'ARRAY_GEOMETRY')
  for start in range(0,2757,64):s.need(a[start:min(start+64,2757)].tobytes()==b[start:min(start+64,2757)].tobytes(),'OLD_ROWS_INDEPENDENT_BYTE_READBACK')
  s.need(Path(newfiles[name]['path']).stat().st_ino!=Path(oldfiles[name]['path']).stat().st_ino,'NO_OLD_HARDLINK');arrays[name]=a
 states=arrays['states'];values=arrays['values'];ords=arrays['source_ordinals'];s.need(np.isin(states[-1],range(8)).all() and np.array_equal((states[-1]!=0).all(axis=1),ords[-1]>=0) and np.array_equal((states[-1]!=0).any(axis=1),ords[-1]>=0),'APPENDED_OBSERVATION_STATE_AXIS');s.need(np.isnan(values[-1][states[-1]!=1]).all() and np.isfinite(values[-1][states[-1]==1]).all(),'NAN_NOT_ECONOMIC_ZERO')
 s.need(w['new_row_QA']['field_checks']==2515 and w['new_row_QA']['quality_and_clock_via_frozen_quote_leaf'] and w['stateproof']['absence_only_after_full_frame_closure'],'503_SLOT_SOURCE_PROJECTION_WITNESS')
 candidate=json.loads((s.HERE/'EXPECTED_CANDIDATE.json').read_bytes());samples=json.loads(s.checked(plan['sample_plan']).read_bytes());s.need(candidate['request']==plan['request'] and candidate['sample_plan']==plan['sample_plan'] and candidate['input_capsule']==w['input_capsule'] and candidate['adapter']==s.pin(s.HERE/'build_expected.py'),'EXPECTED_INPUT_BINDINGS');s.checked(candidate['independent_ast']);s.need(candidate['sample_count']==samples['sample_count']==338 and {tuple(x['key']) for x in candidate['values']}=={tuple(x['key']) for x in samples['samples']},'ORIGINAL312_PLUS26_SUPPLEMENT_CASES')
 with np.load(s.checked(request['input']['reference_mask']),allow_pickle=False) as z:unknown={str(d):int((row==2).sum()) for d,row in zip(z['dates'],z['state'],strict=True)}
 for row in candidate['values']:
  s.need(row['state'] in {'HELD','SOURCE_NULL','FINITE'},'DECLARED_STATE');s.need(row['state']!='FINITE','FINITE_NEEDS_INDEPENDENT_RAW_FIELD_ARITHMETIC_QA')
  s.need(row['exact'] is row['raw'] is None,'NONFINITE_NOT_ZERO')
  s.need((row['state']=='HELD')==bool(row['held_reasons']),'ORIGINAL_HELD_PRIORITY')
  for p in row['reference_reads']:s.need(p['bound'] and p['unknown']==unknown[p['observation']],'UNCHANGED_FULL_REFERENCE_WITNESS')
 return dict(status='SUPPLEMENT_INPUT_AND338_INDEPENDENT_STATE_WITNESSES_VERIFIED_NOT_FACTOR_PRODUCTION',capsule=w['input_capsule'],supplement_witness=s.pin(s.HERE/'SUPPLEMENT_WITNESS.json'),prepare_exit=exit_ref,original_ledger=731,additional_reads=11,old_prefix_independently_compared=True,samples=338,source_frame_QA_from_frozen_Frames=True,source_projection_QA_from_frozen_quote_leaf=True,all_keys_independent_arithmetic=False,formal_increment=0,efficacy_authorized=False,effects=False)
if __name__=='__main__':
 s.need(len(sys.argv)==3,'EXPLICIT_NATIVE_LAUNCH_EXIT_PATHS_REQUIRED')
 result=verify(s.pin(sys.argv[1]),s.pin(sys.argv[2]));print(json.dumps(result))
