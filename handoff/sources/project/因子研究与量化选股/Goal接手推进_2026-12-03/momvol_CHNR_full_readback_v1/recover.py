"""Independent source-owned own-state readback, all output keys/masks/clocks; no producer call."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import importlib.util,sys,json
H=Path(__file__).resolve().parent;G=H.parent;C=G/'momvol_CHNR_fullstate_candidate_v2';N=G/'momvol_CHNR_own192_v2'
s=importlib.util.spec_from_file_location('_readback_existing_input_masks',C/'recover.py');M=importlib.util.module_from_spec(s);sys.modules[s.name]=M;s.loader.exec_module(M)
def main():
 assert sys.argv[1:]==['check','momvol.CHNR.full489869.readback'];assert M.doc(C/'TERMINAL.json');m,axis,arrays,ar,_=M.masks();root=M.doc(G/'momvol_final_state_finish_v2/ROOT_FINAL_STATE_ACCEPTANCE.json');out=M.doc(C/'PRODUCED.json')['output'];seen=set();counts=Counter();old=Counter();new=Counter()
 def own_sources():
  for r in M.rows(root['output']):yield r['native'],r['month'],r['input_state_candidate'],r['signal_available_at'],r['own_qualification']
  for f,e in zip(M.doc(N/'FACTS.json'),M.doc(N/'EXPECTED.json'),strict=True):yield f['native'],f['month'],e['state_candidate'],f['signal_available_at'],f['own_qualification']
 for source,r in zip(own_sources(),M.rows(out),strict=True):
  n,month,own,signal,q=source;key=n,month;assert key==(r['native'],r['month'])and key not in seen;seen.add(key);assert r['input_state_candidate']==own and r['signal_available_at']==signal and r['own_qualification']==q
  mask=m[month];assert int(arrays[month][axis[n]])==1 and q['state']==1 and q['known_at']==mask['qualification_node']['known_at_model'];assert datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(signal)
  if own=='SOURCE_NULL':assert r['state']=='SOURCE_NULL'and r['upper_proof']['upper']<24 and r['whole_reference_pool_used']is False
  else:
   assert mask['unknown']>0 and r['state']=='HELD';proof=r['full_reference_pool_evidence'];assert proof['axis']==ar and proof['raster']==mask['raster']and proof['row_index']==mask['index']and proof['unknown']==mask['unknown']and proof['state_counts']=={str(k):v for k,v in mask['state_counts'].items()}and r['required_reference_leaf_fields_evaluated']is False
  assert r['value']is r['actual_published_at']is r['actual_available_at']is None and r['factor_usable']is False and r['return_zero_fill_calls']==r['finite_arithmetic_cases']==r['formal_credit']==0 and r['all_keys_independent_arithmetic']is False and r['qualification_globally_deployed']is False
  counts[r['state']]+=1;(new if n==119247 else old)[r['state']]+=1
 assert len(seen)==489869 and old==Counter(HELD=425754,SOURCE_NULL=63923)and new==Counter(HELD=192)
 M.save('UNUSED.json',{})if False else None
 (H/'READBACK.json').write_text(json.dumps(dict(status='INDEPENDENT_ALL489869_SOURCE_OWN_KEY_STATE_CLOCK_MASK_READBACK_PASS',keys=len(seen),counts=dict(counts),old_counts=dict(old),new_counts=dict(new),output=out,finite_arithmetic_cases=0,usable0=True,qualification_globally_deployed=False,formal_credit=0),indent=2))
if __name__=='__main__':main()
