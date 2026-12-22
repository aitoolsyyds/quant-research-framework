"""Validate original transaction semantics in memory. Acquire no transaction lock."""
import importlib.util
import json
from pathlib import Path

from readback_33_2014 import HERE, SCOPE, audit, checked, need, pin, read, seal
from resume_monthly import PIPE
import sys


def main():
    sys.addaudithook(audit)
    source = checked({'path':str(PIPE/'validation/month61_annual_posting_v2/post.py'),
                      'sha256':'cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f',
                      'bytes':(PIPE/'validation/month61_annual_posting_v2/post.py').stat().st_size})
    spec = importlib.util.spec_from_file_location('_annual_original_changes',source)
    writer = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(writer)
    receipt = read(HERE/'CANDIDATE_B_RECORD.json')
    shared, ledger = writer.shared, writer.L
    base = shared.snapshot(shared.CTL)
    raw = base['raw']
    initial = json.loads(raw[ledger.PROGRESS])[shared.AXIS]
    added, next_raw = writer.changes(shared.CTL,base,[receipt])
    need(added in ([],[SCOPE]),'UNEXPECTED_SCOPE_CHANGE')
    proposed = json.loads((next_raw or raw)[ledger.PROGRESS])[shared.AXIS]
    delta = 1 if added else 0
    need(proposed['accepted_bucket_years']==initial['accepted_bucket_years']+delta and
         proposed['accepted_keys']==initial['accepted_keys']+delta*31720,'CANDIDATE_TOTAL_DELTA')
    if next_raw:
        new_event = json.loads(next_raw[ledger.EVENTS].splitlines()[-1])
        need(new_event['evidence']==receipt and new_event['slots']==[SCOPE],'ORIGINAL_EVENT_BINDING_CHANGED')
        before_progress,after_progress = [json.loads(s[ledger.PROGRESS]) for s in (raw,next_raw)]
        need(next_raw[ledger.INDEX]==raw[ledger.INDEX] and
             {k:v for k,v in before_progress.items() if k!=shared.AXIS}==
             {k:v for k,v in after_progress.items() if k!=shared.AXIS},'OTHER_FORMAL_AXES_CHANGED')
    memory = base | {'raw':next_raw or raw}
    need(writer.changes(shared.CTL,memory,[receipt])==([],{}),'ORIGINAL_DUPLICATE_NOT_IDEMPOTENT')
    try:
        writer.changes(shared.CTL,memory,[receipt | {'formal_keys':31721}])
    except ValueError as error:
        need('ANNUAL_PRIOR_EVIDENCE_DRIFT' in str(error),'WRONG_CONFLICT_REFUSAL')
        conflict = str(error)
    else:
        raise RuntimeError('Conflicting record did not fail')
    need(shared.snapshot(shared.CTL)==base,'FORMAL_SNAPSHOT_CHANGED_FROM_CONCURRENT_WRITER')
    proof = seal(HERE/'ORIGINAL_POSTING_DRY_RUN.json',{'status':'PASS_IN_MEMORY_ORIGINAL_TRANSACTION_PLANNER',
            'writer':pin(source),'candidate':pin(HERE/'CANDIDATE_B_RECORD.json'),'initial':initial,'proposed':proposed,
            'same_record_replay_added':0,'conflict_refusal':conflict,'added_in_memory':added,
            'formal_snapshot_unchanged':True,'transaction_lock_opened':False,'formal_write':False})
    print(json.dumps(proof,ensure_ascii=False))


if __name__=='__main__':
    main()
