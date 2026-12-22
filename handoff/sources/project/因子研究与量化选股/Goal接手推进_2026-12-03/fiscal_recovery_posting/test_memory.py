"""Original three-file change builder exercised only in memory."""
from copy import deepcopy
import json
import posting as p

def main():
 found=p.collect();approved=found['recovery'];change=p.changes_for(approved);before=found['official'];state=deepcopy(before)
 added,after=change(p.v1.evidence.CTL,state,[approved]);assert added==[p.TASK]
 assert set(after)=={p.L.INDEX,p.L.PROGRESS,p.L.EVENTS}
 index=json.loads(after[p.L.INDEX]);progress=json.loads(after[p.L.PROGRESS]);raw=before['raw']|after
 next_state=dict(raw=raw,index=index,progress=progress,official=before['official']|{k:v['keys'] for k,v in approved['months'].items()})
 assert change(p.v1.evidence.CTL,deepcopy(next_state),[approved])==([],{})
 bad=deepcopy(approved);bad['structure_keys']+=1
 try:change(p.v1.evidence.CTL,deepcopy(next_state),[bad])
 except ValueError:pass
 else:raise AssertionError('changed recovery evidence accepted')
 partial=deepcopy(before);partial['official']['201204']=approved['months']['201204']['keys']
 try:change(p.v1.evidence.CTL,partial,[approved])
 except ValueError:pass
 else:raise AssertionError('partially already credited pair accepted')
 result=dict(status='MEMORY_ONLY_THREE_FILE_TRANSACTION_TESTS_PASSED',new_recovery_once=True,duplicate_noop=True,changed_evidence_rejected=True,overlap_rejected=True,prior_archive_20120203_unchanged=index['pairs']['fiscal162.201202.201203']==before['index']['pairs']['fiscal162.201202.201203'],original_sqlite_result_identity=approved['sqlite_result_identity'],official_write=False)
 (p.HERE/'MEMORY_TEST.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
