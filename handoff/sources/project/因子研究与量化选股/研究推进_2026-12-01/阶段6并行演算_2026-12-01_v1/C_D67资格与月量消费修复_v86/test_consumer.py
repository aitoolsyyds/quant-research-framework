"""Synthetic regression of C85's two findings against unchanged D65/D67."""
from copy import deepcopy
from datetime import date,datetime,timedelta
from hashlib import sha256
from pathlib import Path
import json
import os
import resource
import sys
import time
import traceback

H=Path(__file__).resolve().parent
ROOT=H.parents[3]
C85=H.parent/'C_D67共享输入独立QA_v85'
CHECKS={}
READS=[]
USED=0
DENIED=[]
for v in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','VECLIB_MAXIMUM_THREADS','MKL_NUM_THREADS','POLARS_MAX_THREADS'):
    os.environ[v]='2'
import numpy as np


def audit(event,args):
    global USED
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(ROOT) or '.venv-qlib' in p.parts or '.venv' in p.parts or p.is_relative_to(H):
        return
    if (p.suffix not in {'.py','.json'} or 'dependency_windows' in p.name or
            (args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC))):
        DENIED.append(str(p))
        raise RuntimeError('Outside public code/metadata scope: '+str(p))
    size=p.stat().st_size
    USED+=size
    if USED>64*2**20:
        raise RuntimeError('C86 public controls cap')
    READS.append(dict(path=str(p),bytes=size))


def check(name,ok,evidence=None):
    CHECKS[name]=dict(passed=bool(ok),evidence=evidence)
    if not ok:
        raise AssertionError(name)


def reject(name,call,needle):
    try:
        call()
    except ValueError as error:
        check(name,needle in str(error),str(error))
        return error
    raise AssertionError(name+' accepted')


def fixed_failure():
    b=(C85/'delivery_manifest.json').read_bytes()
    assert sha256(b).hexdigest()=='64c98e8165a66171543656d4b18b8ccfa9eec38fcbd49ebd43fd4ef126a143a1'
    pin=json.loads(b)['files']['run2_result.json']
    b=(C85/'run2_result.json').read_bytes()
    assert (len(b),sha256(b).hexdigest())==(pin['bytes'],pin['sha256'])
    result=json.loads(b)
    failures=result['findings']
    check('original_C85_failures_frozen_for_both_paths',result['exit']==2 and
        failures['geometry_exposes_per_day_unknown_excluded_partition']['evidence']['same_selection_body']
        and failures['direct_tape_volume_uses_explicit_assumed_clock_without_relabel_adapter']['evidence']['direct_tape']['state']=='HELD')


def inputs(c):
    day0='2019-12-31'
    day1='2020-01-02'
    day2='2020-01-03'
    missing='2020-01-06'
    time_unknown='2020-01-07'
    sessions=tuple(dict(session_date=d,close=d+'T21:00:00+00:00') for d in [day0,day1,day2,missing,time_unknown])
    clock={s['session_date']:s['close'] for s in sessions}
    def node(key,day,obs,asof,known,policy,domain=None):
        domain=domain or c.d65.XNAS_DOMAIN
        return dict(key=key,date_key=day,observation=obs,asof_at=asof,known_at_model=known,
                    policy=policy,domain=domain,is_XNAS_roster=domain==c.d65.XNAS_DOMAIN,
                    actual_available_at=None,actual_published_at=None)
    score=day1+'T21:00:01+00:00'
    one=node('DAY:'+day1,day1,day1,clock[day1],clock[day1],c.d65.DAY_POLICY)
    two=node('DAY:'+day2,day2,day2,clock[day2],clock[day2],c.d65.DAY_POLICY)
    delayed=node('DELAYED:201912',day1,day0,score,score,c.d65.DELAYED_POLICY)
    history=node('HISTORY:201912',day0,day0,clock[day1],clock[day0],c.d65.HISTORY_POLICY)
    late=node('DAY:'+missing,missing,missing,clock[missing],clock[missing],c.d65.DAY_POLICY)
    untimed=node('DAY:'+time_unknown,time_unknown,time_unknown,clock[time_unknown],None,c.d65.DAY_POLICY)
    beta=node('BETA:201912',day0,day0,clock[day1],clock[day1],c.d65.MARKET_POLICY,c.d65.MARKET_DOMAIN)
    nodes=[one,two,delayed,history,late,untimed,beta]
    axis=np.arange(1,21053,dtype=np.int64)
    days=np.array([day0,day1,day2])
    states=np.zeros((len(days),len(axis)),np.uint8)
    states[:,[0,1,2,3,6]]=1
    states[1,41]=2
    states[0,87]=2
    states[2,199]=2
    master=np.arange(2,len(axis)+2,dtype=np.int32)
    life=np.broadcast_to(master+5,(3,len(axis))).copy()
    exchange=np.zeros_like(life)
    exchange[1,41]=555
    axes=dict(native=axis,date=days,state=states,master_line=master,life_line=life,exchange_line=exchange)
    def index(a):
        def item(i,d):
            by_node=[dict(key=n['key'],policy=n['policy'],known_at=n['known_at_model']) for n in nodes
                     if n['is_XNAS_roster'] and n['date_key']==d]
            return dict(date=d,counts={k:int((a['state'][i]==code).sum()) for k,code in c.STATE_CODES.items()},nodes=by_node)
        return dict(origin='ARTIFICIAL'+c.ORIGIN_SUFFIX,state_codes=dict(c.STATE_CODES),
                   exact_native_axis_count=len(axis),actual_available_at=None,actual_published_at=None,
                   selected_targets_are_separate=True,source_locator_pins={'irregular-locator':{'sha256':'a'*64}},
                   dates=[item(i,d) for i,d in enumerate(days.tolist())])
    return axes,index,nodes,sessions,(one,two,delayed,history,late,untimed,beta)


def roster_cases(c):
    axes,index,nodes,sessions,(one,two,delayed,history,late,untimed,beta)=inputs(c)
    def supply(a,ix=None,ns=nodes,origin='ARTIFICIAL'):
        return c.PreparedRosterProvider(a,ix if ix is not None else index(a),ns,iter(sessions),origin=origin,
            roster_locator='ARTIFICIAL:C86:state-array',index_locator='ARTIFICIAL:C86:index')
    v=supply(axes)
    r1=v.for_node(one)
    r2=v.for_node(two)
    p=v.as_pools()
    t=p.get(delayed['key'])
    h=p.get(history['key'])
    check('full_21052_per_node_partition_and_shared_axis', len(r1.axis)==21052 and r1.axis is r2.axis
          and r1.eligible=={1,2,3,4,7} and r1.unknown=={42} and len(r1.excluded)==21046
          and r2.unknown=={200} and 42 in r2.excluded)
    check('proper_target_subset_does_not_replace_reference', {1,2,3,4}<t.eligible and p.get(delayed['key']).eligible==t.eligible)
    check('same_date_each_role_keeps_own_policy_and_one_second_clock',
          r1.date_key==t.date_key and r1.eligible==t.eligible and r1.unknown==t.unknown
          and r1.model_at!=t.model_at and c.d67.aware(t.model_at)-c.d67.aware(r1.model_at)==timedelta(seconds=1)
          and r1.policy!=t.policy and h.observation==history['observation']
          and h.asof_at==history['asof_at'] and h.model_at!=h.asof_at)
    check('origin_and_actual_clocks_roundtrip', all(x.origin=='ARTIFICIAL' and
          x.actual_available_at is x.actual_published_at is None for x in (r1,r2,t,h)))
    ref=v.candidate_locator(one,42)
    check('coordinate_preserves_source_row_lanes',ref['array_date_index']==1 and ref['array_native_index']==41
          and ref['source_lines']=={'master_line':43,'life_line':48,'exchange_line':555}
          and f'#{one["key"]}' in ref['roster_locator'])
    change=deepcopy(axes)
    change['state'][1,41]=0
    change['state'][2,41]=2
    v2=supply(change)
    check('C85_unknown_move_affects_own_dates_and_not_selection_or_other_nodes',
          v2.for_node(one).unknown==set() and 42 in v2.for_node(one).excluded
          and v2.for_node(two).unknown=={42,200} and v2.for_node(history)==h
          and v2.for_node(one).eligible==r1.eligible and v2.for_node(two).eligible==r2.eligible)
    # Same rows, but omit a prepared node on a day which another purpose already prepared.
    partial=index(axes)
    partial['dates'][1]['nodes']=[x for x in partial['dates'][1]['nodes'] if x['key']!=delayed['key']]
    v3=supply(axes,partial)
    e=reject('unprepared_node_not_unknown_on_prepared_date',lambda:v3.for_node(delayed),'HELD_ROSTER_NODE_NOT_PREPARED')
    check('unprepared_node_has_held_status_not_another_roster',e.state=='HELD' and v3.for_node(one)==r1)
    q=reject('unprepared_date_not_an_unknown_census',lambda:v.for_node(late),'HELD_ROSTER_DATE_NOT_PREPARED')
    check('unprepared_day_has_held_status',q.state=='HELD')
    reject('unknown_node_clock_held',lambda:v.for_node(untimed),'HELD_UNKNOWN_QUALIFICATION_CLOCK')
    reject('no_model_clock_visibility_until_score_plus_one',
           lambda:v.for_node(delayed,consumer_asof=r1.model_at),'HELD_FUTURE_QUALIFICATION_CLOCK')
    check('exact_modeled_cutoff_is_inclusive',v.for_node(delayed,consumer_asof=t.model_at)==t)
    reject('Beta_domain_is_not_Xnas_reference',lambda:v.for_node(beta),'D66_NOT_AN_XNAS_ROSTER_NODE')
    for k,val in [('policy','WRONG'),('date_key',two['date_key']),('observation',two['date_key']),
                  ('asof_at',two['asof_at']),('actual_available_at',r1.model_at)]:
        reject('untrusted_applicant_mutation_'+k,
            lambda k=k,val=val:v.for_node(dict(one,**{k:val})),'TRUSTED_D65_NODE')
    wrong_plan=[dict(one,policy=c.d65.HISTORY_POLICY),*nodes[1:]]
    reject('D65_itself_checks_bound_plan_policy',lambda:supply(axes,ns=wrong_plan),'policy, date or asof mismatch')
    wrong=index(axes)
    wrong['dates'][1]['nodes'][0]['known_at']=two['known_at_model']
    reject('index_wrong_node_date_clock_refused',lambda:supply(axes,wrong),'INDEX_NODE_POLICY_DATE_OR_CLOCK_MISMATCH')
    reject('real_origin_cannot_be_created_from_artificial_index',lambda:supply(axes,origin='REAL'),'ORIGIN_OR_ACTUAL_CLOCK')
    invalid=deepcopy(axes)
    invalid['state'][0,0]=3
    reject('roster_unknown_distinct_from_invalid_enum',lambda:supply(invalid),'STATE_OR_NATIVE_AXIS')
    invalid=deepcopy(axes)
    invalid['native'][0]=invalid['native'][1]
    reject('duplicate_native_id_rejects',lambda:supply(invalid),'invalid full namespace')
    old=axes['state'].copy()
    axes['state'][2,199]=0
    check('caller_array_mutation_does_not_change_bound_node',v.for_node(two)==r2)
    axes['state'][:]=old
    source_pins=v.source_locator_pins
    source_pins['irregular-locator']['sha256']='CHANGED'
    check('locator_pins_owned_snapshot',v.source_locator_pins['irregular-locator']['sha256']=='a'*64)


def volume_cases(c):
    d1=date(2020,1,2)
    d2=date(2020,1,3)
    t1='2020-01-03T21:00:00+00:00'
    t2='2020-01-06T21:00:00+00:00'
    r1=dict(date=d1,source_row_id=70,volume=0.,field_issue_mask=8,
            assumed_available_at=t1,available_at=None,published_at=None)
    r2=dict(r1,date=d2,source_row_id=71,volume=3.,field_issue_mask=0,assumed_available_at=t2)
    rows=[r1,r2]
    expected=[d1,d2]
    literal=c.d67.aware(t2)
    call=lambda x=rows,grid=expected,full=True,cut=t2,field='assumed_available_at':c.strict_volume(
        x,grid,full_coverage=full,cutoff=cut,model_clock_field=field)
    raw=deepcopy(rows)
    old=c.d67.strict_volume(rows,expected,full_coverage=True)
    good=c.strict_volume(rows,expected,full_coverage=True,cutoff=t2)
    check('C85_direct_tape_to_volume_now_reads_model_clock',old['state']=='HELD' and good==dict(
        state='VALID',reason='VALID_STRICT_MONTH',value=3.0,source_rows=2,expected_sessions=2,
        locators=[70,71],model_at=literal))
    check('no_raw_mutation_or_actual_field_relabel',rows==raw and all(r['available_at'] is r['published_at'] is None for r in rows))
    check('vol_zero_valid_and_close_only_quality_bit_not_disqualifying',call([r1],[d1])['value']==0.0)
    check('exact_784_quality_mask_disqualifies_volume',all(call([dict(r1,field_issue_mask=b)],[d1])['state']=='SOURCE_NULL'
                                                         for b in (16,256,512,784)))
    check('negative_nonfinite_or_source_null_volume_preserves_original_NULL',
          all(call([dict(r1,volume=x)],[d1])['state']=='SOURCE_NULL' for x in (-1.,float('nan'),None)))
    check('incomplete_known_session_vs_missing_coverage',call([r1])['state']=='SOURCE_NULL' and call(full=False)['state']=='HELD')
    check('no_observations_known_census_source_null',call([],expected)['reason']=='NO_SOURCE_OBSERVATIONS')
    check('unknown_and_late_model_clocks_hold_without_partial_sum',
          all(v['state']=='HELD' and v['value'] is None and v['locators']==[70,71] for v in
              (call([r1,dict(r2,assumed_available_at=None)]),call(cut='2020-01-06T20:59:59+00:00'))))
    custom=[dict(r,explicit_model_at=r['assumed_available_at'],assumed_available_at=None) for r in rows]
    check('explicit_custom_model_field_uses_named_clock_only',call(custom,field='explicit_model_at')==good and call(custom)['state']=='HELD')
    reject('actual_clock_field_cannot_be_selected_as_model',lambda:call(field='available_at'),'EXPLICIT_MODEL_CLOCK_FIELD')
    reject('actual_quotes_clock_cannot_be_populated_or_relabelled',
           lambda:call([dict(r1,available_at=t1),r2]),'MUST_STAY_NULL')
    reject('duplicate_exchange_session_always_rejects',
           lambda:call([r1,r1]),'STRICT_VOLUME_SESSION_AXIS')
    old_typed=[dict(r,available_at=r['assumed_available_at']) for r in rows]
    check('old_D67_Kernel_original_aggregation_parity_and_api',c.d67.strict_volume(old_typed,expected,full_coverage=True)==good)


if __name__=='__main__':
    start=time.monotonic()
    print(f'C86 START PID {os.getpid()}',flush=True)
    sys.addaudithook(audit)
    error=None
    rc=1
    try:
        import consumer as c
        fixed_failure()
        roster_cases(c)
        volume_cases(c)
        rc=0
    except BaseException:
        error=traceback.format_exc()
        print(error,flush=True)
    finally:
        rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
        if rss>1024*2**20:
            rc=2
        obj=dict(pid=os.getpid(),exit=rc,wall_seconds=time.monotonic()-start,peak_rss_bytes=rss,
            logical_control_bytes=USED,checks=CHECKS,read_ledger=READS,denied=DENIED,error=error,threads=2,
            actual_roster_quote_fiscal_beta_body_reads=0,formulas=0,efficacy=0)
        tag=sys.argv[1] if len(sys.argv)>1 else 'run1'
        with (H/f'{tag}_result.json').open('x') as f:
            json.dump(obj,f,ensure_ascii=False,indent=2)
        print(f'C86 END PID {os.getpid()} exit {rc} checks {len(CHECKS)} RSS {rss}',flush=True)
    sys.exit(rc)
