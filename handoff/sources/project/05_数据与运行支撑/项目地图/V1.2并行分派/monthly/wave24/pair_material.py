"""Describe a future shared-lease handoff without issuing a joint production slot."""
from datetime import datetime
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import REAL_LOCK,checked,load,need,observed_openers,pin,read,seal


def day_metadata():
    h = load('_daily6_original_read_only_queue',LANES/'daily6/wave7/handoff52.py')
    raw = h.raw_formal()
    baseline = h.assess(raw,h.S.pin(h.W.CANDIDATE))
    scope = baseline['current_earliest']
    need(scope=='other39-daily6.55.2023','DAILY_NEXT_SLOT_CHANGED')
    accepted_path = LANES/'daily6/wave12/moderator_54_acceptance/FORMAL_ACCEPTANCE.json'
    previous = read(accepted_path)
    booked, = [e for line in raw['raw'][h.L.EVENTS].splitlines() if (e:=json.loads(line)).get('task_id')=='other39-daily6.54.2023']
    need(booked['task_id']==previous['task']=='other39-daily6.54.2023' and booked['evidence']==previous['candidate']
         and previous['status']=='PASS_DAILY6_54_2023_OFFICIAL' and previous['repeat_added']==0
         and (booked['keys'],booked['samples'])==(66312,72),'54_2023_FORMAL_PREDECESSOR_MISMATCH')
    checked(booked['evidence'])
    matrix = h.frozen_matrix()
    row = matrix[scope]
    frozen = h.S.FROZEN/scope/'execution_v1'
    ready = read(frozen/'READY.json')
    plan = read(checked(ready['first_bucket_plan']))
    sample = read(checked(ready['sample_plan']))
    source = read(checked(row['scope']))
    need(ready['full_keys']==plan['output_keys']==row['keys']==71436 and row['samples']==72
         and source['samples']==sample['samples'] and len(sample['samples'])==72
         and not plan['execution_enabled'] and plan['projected_raw_archive_bytes']==0,'DAILY55_FROZEN_SCOPE_DRIFT')
    launchers = []
    for p in sorted((LANES/'daily6').glob('wave*/PAIR_DAILY_BINDING.json')):
        obj = read(p)
        if obj['daily']['scope']!=scope:
            continue
        day = obj['daily']
        need(obj['candidate_precheck_passed'] and not obj['controller_slot_supplied']
             and day['keys']==row['keys'] and day['samples']==row['samples'],'EXACT_DAILY55_LAUNCHER_NOT_READY')
        for k in ('staging','launcher','native_control'):
            checked(day[k])
        launchers.append(pin(p))
    need(len(launchers)<=1,'COMPETING_DAILY55_LAUNCH_BINDINGS')
    return {'scope':scope,'prior_official':pin(accepted_path),'official_axis':baseline['axis'],'queue':pin(h.QUEUE/'QUEUE.json'),
            'frozen_scope':row['scope'],'frozen_ready':pin(frozen/'READY.json'),'plan':ready['first_bucket_plan'],
            'sample':ready['sample_plan'],'keys':row['keys'],'sample_count':row['samples'],'row_groups':plan['exact_candidate_frame_count'],
            'cache_file_count':len(plan['parts']),'resource_caps':plan['caps'],'exact_launcher_binding':launchers[0] if launchers else None,
            'market_or_oracle_payloads_opened_in_this_metadata_collection':False}


def recent_phases():
    old = (MONTHLY/'wave18/recovery',MONTHLY/'wave20/month61.33.2014',MONTHLY/'wave22/month61.43.2014')
    runs = []
    for owner in old:
        p = owner/'VERIFIED.json'
        v = read(p)
        for key in ('native_compute','native_B'):
            checked(v[key]['receipt'])
        runs.append({'scope':v['scope'],'keys':v['B_summary']['full_keys'],'source':pin(p),
                     'compute_wall_seconds':v['native_compute']['seconds'],'B_wall_seconds':v['native_B']['seconds'],
                     'compute_peak_group_rss_sampled':v['native_compute']['peak_group_rss_sampled'],
                     'B_peak_group_rss_sampled':v['native_B']['peak_group_rss_sampled']})
    ranges = {k:[min(x[k] for x in runs),max(x[k] for x in runs)] for k in ('compute_wall_seconds','B_wall_seconds',
               'compute_peak_group_rss_sampled','B_peak_group_rss_sampled')}
    return {'observed_source_runs':runs,'observed_phase_envelope':ranges,
            'planning_anchor':'33/2014 same bucket and similar key count, round to 180 seconds compute and 36 seconds B. No production duration guarantee.',
            'monthly_phase_seconds_estimate':{'compute':180,'check':36},'actual_concurrent_peak_measured_here':False}


def main():
    m = read(HERE/'MONTH_CONTROL.json')
    a = read(HERE/'INPUT_AND_NATIVE_ADMISSION.json')
    need(a['bound_control']==pin(HERE/'MONTH_CONTROL.json') and a['status']=='PASS_NATIVE_MONTHLY_READ_ONLY_ADMISSION_EXACT_HASHES',
         'MONTHLY_ADMISSION_RECORD_REQUIRED')
    owner = Path(m['month']['owner'])
    private = Path(m['month']['private_lock'])
    mine = observed_openers(private)
    need(not mine and not (owner/'runs').exists() and not (owner/'native_state').exists(),'MONTHLY_PRIVATE_LEASE_OR_OUTPUT_ALREADY_OWNED')
    day = day_metadata()
    recent = recent_phases()
    global_holders = observed_openers(REAL_LOCK)
    original = MONTHLY/'wave23/RELEASE.json'
    old = read(original)
    sources = {k:old['files'][k] for k in ('coordinator','month_worker','admission')}
    for x in sources.values():
        checked(x)
    cap = m['resource']['work_resource']
    peer = day['resource_caps']
    pair = {'status':'MONTH_READY_DAILY_QUEUE_BOUND_NO_JOINT_SLOT_ISSUED','at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
            'monthly':m['month'],'month_control':pin(HERE/'MONTH_CONTROL.json'),'month_native_admission':pin(HERE/'INPUT_AND_NATIVE_ADMISSION.json'),
            'daily':day,'previous_real_pair_framework':pin(original),'framework_components':sources,
            'shared_lock':str(REAL_LOCK),'observed_openers_metadata_only':global_holders,'private_lock_openers_metadata_only':mine,
            'combined_declared_caps':{'compute_rss':cap['rss_bytes']+peer['rss_bytes'],'threads':cap['threads']+peer['threads'],
                                      'output_bytes':cap['output_bytes']+peer['output_bytes'],'disk_reserve':peer['min_free_disk_bytes']},
            'monthly_resource_estimate':recent,'month_private_lease_retained_through_both_native_phases':True,
            'run_design':['After signed joint order and real predecessor releases, acquire the original flock once in coordinator.',
                          'Use the exact daily native launcher with borrowed descriptor; bind owner/plan/terminal before monthly fork.',
                          'Use the Wave24 month node with inherited shared descriptor and original bucket-33 private lease; numeric definitions and original B stay unchanged.',
                          'Re-run exact monthly hash and current formal owner checks before dispatch; verify both original waits and descriptor drain separately.'],
            'activation_missing':['Coordinator scheduling time and signed order','New exact day plan/owner/launcher binding' if not day['exact_launcher_binding'] else 'Current day final scheduler plan on exact owner'],
            'real_shared_lock_opened':False,'production_started':False,'formal_write':False}
    print(json.dumps(seal(HERE/'PAIR_HANDOFF.json',pair),ensure_ascii=False))


if __name__=='__main__':
    main()
