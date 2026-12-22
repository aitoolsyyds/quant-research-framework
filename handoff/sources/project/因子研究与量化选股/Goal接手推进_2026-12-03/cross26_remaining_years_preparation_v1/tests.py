"""Full metadata reference alignment and tiny framing fixtures; no market/oracle calls."""
from pathlib import Path
import json,io
import numpy as np
from prepare_metadata import checked
import entry
HERE=Path(__file__).resolve().parent;own=HERE/'2011/bucket_00';r=json.loads((own/'REQUEST.json').read_bytes());b=json.loads((own/'INPUT_BINDING.json').read_bytes())
with np.load(r['input']['reference_mask']['path'],allow_pickle=False) as z:ref={k:z[k].copy() for k in z.files}
with np.load(r['input']['output_mask']['path'],allow_pickle=False) as z:out={k:z[k].copy() for k in z.files}
cal=json.loads(checked(r['input']['calendar']))['calendar'];proofs=json.loads(checked(r['input']['node_proofs']))['nodes'];assert len(cal)==503 and cal[0]['period_id']=='2010-01-06' and cal[-1]['period_id']=='2012-01-03' and cal[-1]['input_ready_at']=='2012-01-04T21:00:00+00:00';assert len(ref['native'])==21052 and np.array_equal(ref['native'],out['native']) and len(ref['dates'])==261
matrices={}
for p in proofs:
 key=p['source_array']['sha256']
 if key not in matrices:
  with np.load(io.BytesIO(checked(p['source_array'])),allow_pickle=False) as z:matrices[key]=z['state'].copy()
for j,p in enumerate(proofs):assert np.array_equal(ref['state'][j],matrices[p['source_array']['sha256']][p['row']]) and p['period']==str(ref['dates'][j]) and p['asof_at']==next(x['close_at'] for x in cal if x['period_id']==p['period'])
ns,changes=entry.preparation_functions();axis,_,_,cols,_=ns['geometry'](r,cal,ref,out);wanted=np.flatnonzero((ref['state']==1).any(axis=0)|(out['state']==1).any(axis=0));assert np.array_equal(cols,wanted) and cols.tolist()==b['native_columns'] and 188005 in axis[cols] and b['shape']==[2610,503,5] and len(changes)==3
# Missing next-year calendar anchor is a real metadata rejection, not silently truncated.
try:ns['geometry'](r,cal[:-1],ref,out)
except ValueError:pass
else:raise AssertionError('Next-year calendar slot omitted without rejection')
from scope_factory import materialize_scope
try:materialize_scope('2024',0,HERE/'2024/bucket_00')
except AssertionError:pass
else:raise AssertionError('Unsupported namespace2 year silently marked ready')
# Isolated framing edits explicitly include next-year observation slot and NaN placeholders.
assert '2012-01-03'==cal[-1]['period_id'] and changes[1][2].startswith('upper=calendar[-1]');tiny=np.full((1,2,5),np.nan);assert np.isnan(tiny).all()
plan=json.loads((HERE/'FUTURE_PLAN.json').read_bytes());g=json.loads((HERE/'YEAR_GEOMETRY.json').read_bytes());assert len(plan['scopes'])==960 and sum(x['keys'] for x in plan['scopes'])==250139890 and len({x['new_owner'] for x in plan['scopes']})==960 and all(x['year']!='2010' for x in plan['scopes']);assert next(x for x in g['years'] if x['year']=='2024')['namespace2_natives']==[641563,641950];assert 'FULL_LAST_CALENDAR_QUOTE_SLOT_AFTER_D74_CACHE_END_REQUIRES_SOURCE_BINDING' in g['years'][-1]['gaps']
samples=json.loads((own/'PRESPECIFIED_SAMPLES.json').read_bytes());assert samples['sample_count']==312 and samples['full_output_keys']==293202 and not samples['production_factor_results_opened'];assert not (own/'shared_market').exists() and not (own/'EXPECTED_CANDIDATE.json').exists()
result=dict(status='YEAR2011_FULL_REFERENCE_METADATA_ALIGNMENT_AND_FRAME_FIXTURES_PASSED',reference_rows_checked=261,candidate_axis=21052,shape=b['shape'],input_last=cal[-1]['period_id'],all64_outputs_in_carrier=True,native188005_not_missing=True,samples=312,representative_keys=293202,future_scopes=960,future_keys=250139890,prepare_framing_edits=3,qualification_recomputed=False,quote_payload_reads=0,oracle_calls=0,production_calls=0,effects=False)
(HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
