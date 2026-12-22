"""Exercise original transaction planning without official writes."""
import post,json,copy
from pathlib import Path
H=Path(__file__).resolve().parent
f=post.collect();assert not f['report']['exceptions']
state=copy.deepcopy(f['official']);fn=post.changes_for(f['recovery']);records=f['report']['verified']
added,after=fn(post.old.v1.evidence.CTL,state,records);assert post.TASK in added
# The transaction mutates its supplied in-memory state, as the original writer expects.
again,duplicate=fn(post.old.v1.evidence.CTL,state,records);assert again==[] and duplicate=={}
bad=copy.deepcopy(records);r=next(r for r in bad if r['task_id']==post.TASK);r['structure_keys']+=1
try:fn(post.old.v1.evidence.CTL,copy.deepcopy(f['official']),bad)
except (ValueError,AssertionError):pass
else:raise AssertionError('DRIFT_NOT_REJECTED')
for key,value in f['official']['index']['pairs'].items():assert state['index']['pairs'][key]==value,'PRIOR_RECORD_CHANGED'
report=dict(status='IN_MEMORY_ORIGINAL_TRANSACTION_TESTS_PASSED',tests=['first_add_exact_06_07','duplicate_noop','fabricated_key_count_rejected','all_prior_indexed_records_unchanged'],added=added,official_write=False,effects=False)
(H/'MEMORY_TEST.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(report,ensure_ascii=False))
