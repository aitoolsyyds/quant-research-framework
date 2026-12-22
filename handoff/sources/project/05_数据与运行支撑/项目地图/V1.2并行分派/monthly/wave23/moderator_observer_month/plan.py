"""Exercise the original annual posting planner in memory without taking its lock."""
import importlib.util
import json
import sys

from readback import HERE,SCOPE,KEYS,audit
from pair_parent import need,pin,read,seal
from resume_monthly import PIPE


def main():
    sys.addaudithook(audit)
    code = PIPE/'validation/month61_annual_posting_v2/post.py'
    ref = pin(code)
    need(ref['sha256']=='cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f','ORIGINAL_ANNUAL_PLANNER_CHANGED')
    spec = importlib.util.spec_from_file_location('_original_month61_annual_planner',code)
    writer = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(writer)
    shared,ledger = writer.shared,writer.L
    record = read(HERE/'CANDIDATE_B_RECORD.json')
    base = shared.snapshot(shared.CTL)
    raw = base['raw']
    added,projected = writer.changes(shared.CTL,base,[record])
    need(added in ([],[SCOPE]),'UNEXPECTED_FORMAL_AXIS_CHANGE')
    projected = projected or raw
    a,b = [json.loads(r[ledger.PROGRESS]) for r in (raw,projected)]
    before,after = a.pop(shared.AXIS),b.pop(shared.AXIS)
    need(a==b and raw[ledger.INDEX]==projected[ledger.INDEX] and
         after['accepted_bucket_years']==before['accepted_bucket_years']+len(added) and
         after['accepted_keys']==before['accepted_keys']+len(added)*KEYS,'OTHER_CONTROL_OR_ANNUAL_DELTA_CHANGED')
    memory = base|{'raw':projected}
    need(writer.changes(shared.CTL,memory,[record])==([],{}),'REPEAT_IN_MEMORY_CHANGED_RESULTS')
    try:
        writer.changes(shared.CTL,memory,[record|{'formal_keys':KEYS+1}])
    except ValueError as exc:
        need(str(exc)=='ANNUAL_PRIOR_EVIDENCE_DRIFT','UNEXPECTED_CONFLICT_RESULT')
        conflict = str(exc)
    else:
        raise ValueError('CONFLICTING_ANNUAL_EVIDENCE_ACCEPTED')
    need(shared.snapshot(shared.CTL)==base,'FORMAL_SOURCE_CHANGED_DURING_MEMORY_PLAN')
    result = seal(HERE/'ORIGINAL_POSTING_DRY_RUN.json',{'status':'PASS_ORIGINAL_ANNUAL_PLAN_IN_MEMORY',
        'planner':ref,'candidate':pin(HERE/'CANDIDATE_B_RECORD.json'),'initial':before,'hypothetical_after':after,
        'in_memory_added':added,'repeat_in_memory_added':0,'conflict_rejected':conflict,
        'official_controls_unchanged':True,'official_write':False,'posting_lock_opened':False})
    print(json.dumps(result,ensure_ascii=False))


if __name__=='__main__':
    main()
