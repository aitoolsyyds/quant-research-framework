"""Exercise the unchanged monthly writer on a freshly captured post-Daily57 ledger."""
from datetime import datetime
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
OBS = HERE.parent
sys.path.insert(0,str(OBS))
from rehearse import digests, exercise, guard, original_03_controls, writer
from readback import KEYS, SCOPE, checked, need, pin, read, seal

DAILY_AXIS = 'OTHER39_daily6_formal_axis_current'
FISCAL_AXIS = 'FISCAL162_formal_axis_current'
DAILY_SCOPE = 'other39-daily6.57.2023'
FISCAL_SCOPE = 'fiscal162.201808.201809'
LANES = OBS.parents[2]


def compare_prior(publisher, before, now):
    shared, L = publisher.shared,publisher.L
    est = Path(LANES/'daily6/wave15/moderator_candidate/MODERATOR_FORMAL_ACCEPTANCE.json')
    fiscal = Path(LANES/'fiscal/wave15/formal_post_candidate/FORMAL_ACCEPTANCE.json')
    daily_ref,fiscal_ref = pin(est),pin(fiscal)
    daily,fproof = read(checked(daily_ref)),read(checked(fiscal_ref))
    x,y = before['raw'],now['raw']
    old,new = [json.loads(s[L.PROGRESS]) for s in (x,y)]
    changes = sorted(k for k in old.keys()|new.keys() if old.get(k)!=new.get(k))
    need(changes==[DAILY_AXIS] and x[L.INDEX]==y[L.INDEX] and y[L.EVENTS].startswith(x[L.EVENTS]),
         'BASELINE_DRIFT_IS_NOT_ONLY_DAILY57')
    rows = [json.loads(line) for line in y[L.EVENTS][len(x[L.EVENTS]):].splitlines()]
    need(len(rows)==1 and rows[0]==daily['event'] and rows[0]['event']=='OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1'
         and rows[0]['task_id']==DAILY_SCOPE and rows[0]['slots']==[DAILY_SCOPE]
         and (rows[0]['keys'],rows[0]['samples'])==(75840,72) and not rows[0]['effects'],
         'DAILY57_ONLY_ONE_EXACT_SIGNED_EVENT')
    need(daily['added']==[DAILY_SCOPE] and not daily['repeat_added'] and
         daily['other_axes_and_fiscal_index_unchanged'] and daily['progress']==new[DAILY_AXIS]
         and rows[0]['evidence']==daily['candidate'],'DAILY57_FORMAL_ACCEPTANCE_DIFFERS')
    need((old[DAILY_AXIS]['accepted_bucket_years'],old[DAILY_AXIS]['accepted_keys'])==(895,53345838)
         and (new[DAILY_AXIS]['accepted_bucket_years'],new[DAILY_AXIS]['accepted_keys'])==(896,53421678),
         'DAILY57_DELTA_NOT_EXACT')
    current_month,current_fiscal = new[shared.AXIS],new[FISCAL_AXIS]
    fiscal_index = pin(shared.CTL/L.INDEX) if now['raw'][L.INDEX]==(shared.CTL/L.INDEX).read_bytes() else None
    need((current_month['accepted_bucket_years'],current_month['accepted_keys'])==(653,18835275)
         and fproof['scope']==FISCAL_SCOPE and fproof['added']==[FISCAL_SCOPE] and fproof['repeat_added']==0
         and (len(current_fiscal['accepted_periods']),current_fiscal['accepted_keys'])==
             (fproof['official_months'],fproof['official_keys'])==(106,40761630)
         and {'201808','201809'}.issubset(current_fiscal['accepted_periods'])
         and fproof['formal_index']==fiscal_index,'FORMAL_MONTHLY_AND_FISCAL_BASELINE_CHANGED')
    return {'changes':changes,'append':rows[0],'daily_formal':daily_ref,'fiscal_formal':fiscal_ref,
            'daily_axis':new[DAILY_AXIS],'fiscal_axis':current_fiscal,'month_axis':current_month,
            'fiscal_index_ref':fiscal_index}


def main():
    sys.addaudithook(guard)
    publisher = writer()
    shared,L = publisher.shared,publisher.L
    record_ref = pin(OBS/'CANDIDATE_B_RECORD.json')
    record = read(checked(record_ref))
    prior = shared.snapshot(OBS/'baseline_653_exact')
    need(digests(prior['raw'])==read(OBS/'BASELINE_PIN.json')['sha256_by_filename'],'OLD_BASELINE_DRIFT')
    first = shared.snapshot(shared.CTL)
    difference = compare_prior(publisher,prior,first)
    need(shared.snapshot(shared.CTL)==first,'CURRENT_OFFICIAL_SOURCE_MOVED_DURING_READ_BACK')
    archive = HERE/'baseline_post_daily57'
    archive.mkdir()
    for name,raw in first['raw'].items():
        with (archive/name).open('xb') as target:
            target.write(raw)
    copy = shared.snapshot(archive)
    need(copy==first,'CAPTURED_THREE_FILE_BYTES_MISMATCH')
    eligible,preview = publisher.changes(shared.CTL,copy,[record])
    need(eligible==[SCOPE],'CURRENT_SCOPE_NOT_ONE_FRESH_CANDIDATE')
    progress = json.loads(preview[L.PROGRESS])
    axis = progress[shared.AXIS]
    need((axis['accepted_bucket_years'],axis['accepted_keys'])==(654,18835275+KEYS),'MONTHLY_CURRENT_BASELINE_DELTA')
    prior03 = original_03_controls()
    cases = {case:exercise(publisher,copy,record,HERE/'transactions'/case) for case in ('before_events','after_events')}
    for case,result in cases.items():
        final_dir = HERE/'transactions'/case/'ledger_copy'
        trial = shared.snapshot(final_dir)
        final_progress = json.loads(trial['raw'][L.PROGRESS])
        need(final_progress[DAILY_AXIS]==difference['daily_axis'] and final_progress[FISCAL_AXIS]==difference['fiscal_axis']
             and final_progress[shared.AXIS]==axis and trial['raw'][L.INDEX]==copy['raw'][L.INDEX]
             and trial['raw'][L.EVENTS].startswith(copy['raw'][L.EVENTS])
             and result['recovered']==[SCOPE] and result['replay_added']==[],'PRIVATE_RESULT_CHANGED_DAILY_OR_FISCAL')
    after03 = original_03_controls()
    need(prior03==after03,'ORIGINAL_03_CONTROLS_CHANGED')
    finish = shared.snapshot(shared.CTL)
    result = seal(HERE/'REBASED_RESULT.json',{
        'status':'PASS_ON_ACTUAL_POST_DAILY57_FORMAL_SNAPSHOT','at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
        'scope':SCOPE,'candidate':record_ref,'original_publisher':pin(Path(publisher.__file__).resolve()),
        'original_publisher_ledger':pin(Path(L.__file__).resolve()),'baseline_delta':difference,
        'captured_baseline':{n:pin(archive/n) for n in L.NAMES},'source_before_and_after':{
          'captured':digests(first['raw']),'readback_after':digests(finish['raw'])},
        'official_source_identical_during_copy_checks':finish==first,'native_copy_checks':cases,
        'output_month_axis':axis,'daily_axis_preserved':True,'fiscal_index_and_axis_preserved':True,
        'unchanged_03_control_pins':after03,'formal_write_by_this_lane':False,'production_lock_opened':False,
        'remaining':'Main controller uses the pinned monthly candidate with the original official transaction.'})
    print(json.dumps(result,ensure_ascii=False))


if __name__=='__main__':
    main()
