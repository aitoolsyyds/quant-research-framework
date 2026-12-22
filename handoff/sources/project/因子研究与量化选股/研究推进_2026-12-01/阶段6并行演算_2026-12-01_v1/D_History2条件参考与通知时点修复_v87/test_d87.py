"""Artificial native provider and literal checks for the cutoff and arithmetic boundary."""
from datetime import date
from decimal import Decimal
from fractions import Fraction
import json
import os
from pathlib import Path
from types import SimpleNamespace
import sys

from dual import calculate_dual, load_service
from provider_v2 import provider_type

H = Path(__file__).resolve().parent
sys.path.insert(0,str(H.parent/'D_History2可观测参考子池_v86'))
from run_observed import controls, legacy
sys.path.pop(0)


def main(dest):
    _, producer, plan, readset, _, _, _ = controls()
    modules = legacy(producer, fixtures=True)
    engine, old_runner, art = (modules[k] for k in ('history2','run','test_history2'))
    old = old_runner.load_service(plan)
    fixed, collect = load_service(old)
    assert fixed.__base__ is old.HistoryProvider and collect.__globals__['HistoryProvider'] is fixed
    service = SimpleNamespace(**(vars(old)|{'HistoryProvider':fixed}))
    math = engine.history_components(plan['code'])
    conf = json.loads((H/'proposed_configuration_v2.json').read_bytes())
    mean, rd = engine.SOURCES
    a, b, c, d = art.SIDS
    checks = []
    artifacts = {}

    def check(ok, name):
        assert ok,name
        checks.append(name)

    def fixture(unknown_eligible=False):
        return art.fixture(readset,service,unknown_eligible=unknown_eligible)

    def provided(base, typ, notes, sessions=None):
        p = typ(base.c,base.roster,sessions or base.sessions,base.master,base.routes,notes)
        p.rows,p.unknown,p.unscoped,p.ordinal_part,p.coverage = (
            base.rows,base.unknown,base.unscoped,base.ordinal_part,base.coverage)
        return p

    def notice(sid, day, line, periods=None, concepts=None):
        return dict(snapshot_notice_native_id=sid,source_csv_record_number=line,source_fields=dict(
            permaticker=sid.split(':')[1],filing_date=day,affected_periods=periods,affected_concepts=concepts))

    def get(p, sid=a, key='HISTORY:202005', rp=date(2019,11,30), f='revenueusd'):
        return p.report(key,sid,rp,f)

    early = fixture()
    days,times = zip(*[(d,t) for d,t in zip(*early.sessions,strict=True) if d<=date(2020,12,31)],strict=True)
    last = date(2020,12,31)
    ds = (*days,last)
    ts = (*times, art.close(last))
    future = notice(a,'2020-12-31',7)
    old_p = provided(early,old.HistoryProvider,[future],(ds,ts))
    new_p = provided(early,fixed,[future],(ds,ts))
    r0,r1,r2 = get(early),get(old_p),get(new_p)
    check(r0['state']=='VALID' and r1['reason']=='UNRESOLVED_NONRELIANCE_FILING_DAY'
          and r1['notice_locators']==['D55:NOTICE:7'] and r2==r0,
          'OLD_D81_PIT_FAILURE_REPRODUCED_AND_V2_ELIMINATES_IT')
    artifacts['late_notice'] = dict(node='HISTORY:202005',old_state=r1['state'],old_reason=r1['reason'],
                                    new_state=r2['state'],filing='2020-12-31',cutoff=r2['cutoff'])
    today=date(2020,6,1)
    x = [(d,t) for d,t in zip(*early.sessions,strict=True) if d<=today]
    same = provided(early,fixed,[notice(a,'2020-06-01',8)],tuple(zip(*x,strict=True)))
    check(get(same)==r0, 'CUTOFF_DAY_UNMAPPED_NOTICE_CANNOT_PASS_STRICT_NEXT_SESSION')
    # Diagnostic node after an intentionally truncated calendar. Its filing day
    # is known, its model time is not, so a potentially affected report remains held.
    kv = {k:dict(node=dict(v["node"])) for k,v in new_p.roster.nodes.items()}
    kv['HISTORY:202105']['node']['asof_at']='2021-01-04T21:00:00+00:00'
    p1 = provided(early,fixed,[future],(ds,ts))
    p1._node = lambda k: kv[k]['node']
    held = get(p1,key='HISTORY:202105')
    check(held['reason']=='UNRESOLVED_NONRELIANCE_NEXT_SESSION_CLOCK' and held['selection_clock'] is None
          and held['underlying_selection_clock']==r0['selection_clock']
          and held['notice_locators']==['D55:NOTICE:7'],'PAST_BUT_UNMAPPED_NOTICE_HELD_WITH_ORIGINAL_VINTAGE')
    p2 = provided(early,fixed,[notice(a,'unparseable',9,'seller free text','not a validated field map')])
    held = get(p2)
    check(held['reason']=='UNRESOLVED_NONRELIANCE_FILING_DAY' and held['actual_available_at'] is None
          and held['selection_clock'] is None and held['version_ordinals']==r0['version_ordinals']
          and held['notice_locators']==['D55:NOTICE:9'] and held['untimed_notice_evidence'][0]['filing_day'] is None
          and get(p2,sid=b)==get(early,sid=b), 'MISSING_NOTICE_TIME_NATIVE_LOCAL_AND_NOT_IMPUTED')
    beyond = provided(early,fixed,[notice(a,'2021-01-01',11)],(ds,ts))
    check(get(beyond)==r0 and beyond.timing_gaps[a][0]['filing_day']==date(2021,1,1),
          'LATER_THAN_CALENDAR_RETAINED_FOR_DIAGNOSIS_EXCLUDED_AT_EARLY_CUTOFF')
    mapped = provided(early,fixed,[notice(a,'2020-05-31',10)])
    check(get(mapped)['reason']=='DEPENDENT_NONRELIANCE_SCOPE_REVIEW'
          and get(mapped)['notice_locators']==['D55:NOTICE:10']
          and get(mapped)['selection_clock']=='2020-06-01T21:00:00+00:00',
          'MAPPED_NOTICE_C68_D60_NEXT_CLOCK_UNCHANGED')

    req = art.scope()
    refs = {'202105':dict(artificial_strict_only=True)}
    rp = date(2020,11,30)
    def run(p):
        log,commits=[],[]
        s,o,counts=calculate_dual(engine,p,fixed,req,math,conf,refs,log.append,
            checkpoint=lambda arm,period,rows: commits.append((arm,period,len(rows))))
        check(commits == [('strict_same_provider','202105',4),('conditional_subpool','202105',4)],
              'SHARED_PROVIDER_BOTH_ARM_CHUNK_COMMIT')
        return ({(r['source_id'],r['security_id']):r for r in s},
                {(r['source_id'],r['security_id']):r for r in o},counts,log)

    s0,o0,count,log = run(early)
    check(all((s0[k]['value_status'],s0[k]['raw_value'],s0[k]['latest_input_available_at'])==
              (o0[k]['value_status'],o0[k]['raw_value'],o0[k]['latest_input_available_at']) for k in s0)
          and o0[mean,a]['raw_exact_rational_diagnostic']==Fraction(2)
          and o0[rd,a]['diagnostic']['rd_intensity_tercile']==3
          and abs(o0[rd,a]['raw_value']) < Decimal('1e-60'),
          'SAME_PROVIDER_KNOWN_PEERS_MATCH_LITERAL_AND_CLOCK')
    _,_,future_counts,future_audit=run(new_p)
    check(future_counts['conditional_subpool']['202105:'+mean]==count['conditional_subpool']['202105:'+mean]
          and all('D55:NOTICE:7' not in str(r) for r in future_audit if r['kind']=='RANK_MEMBER_INPUT'),
          'LATE_UNMAPPED_NOTICE_DOES_NOT_SHRINK_EARLIER_RANK_DISTRIBUTIONS')
    check(set(s0)==set(o0) and all('CONDITIONAL_SUBPOOL' in o0[k]['variant_key']
          and 'STRICT_SAME_PROVIDER' in s0[k]['variant_key']
          and o0[k]['strictD84result_ref']['key']==s0[k]['strictD84result_ref']['key'] for k in s0),
          'SEPARATE_VARIANT_KEYS_AND_SAME_COMPARISON_IDENTITIES')
    normal={f:get(early,key=art.TARGET,rp=rp,f=f) for f in ('revenue','rnd')}
    check(early.check_native_rd_pair(a,normal)==normal and len(normal['revenue']['version_ordinals'])==1,
          'NATIVE_PAIR_SINGLE_EXACT_SAME_REPORT_ORDINAL_ACCEPTED')

    mixed = fixture()
    original_report = mixed.report
    def split_ord(key,sid,period,field):
        cell=original_report(key,sid,period,field)
        if sid==b and key==art.TARGET and field=='rnd' and period==rp:
            new=max(mixed.ordinal_part)+1
            original=cell['version_evidence'][0]
            return dict(cell,version_ordinals=[new],version_evidence=[dict(original,ordinal=new)],
                        source_parts=['ARTIFICIAL_ALTERNATE_VINTAGE'])
        return cell
    mixed.report = split_ord
    cross,sub,ch,_ = run(mixed)
    pair = mixed.rd_rows(art.TARGET,b)['rows'][-1]['cells']
    check(all(pair[f]['state']=='HELD_UNKNOWN' and pair[f]['reason']==
        'UNRESOLVED_RD_NATIVE_SAME_REPORT_VINTAGE_UNIT_PROOF' for f in ('revenue','rnd'))
          and pair['revenue']['version_ordinals']!=pair['rnd']['version_ordinals'], 'DIFFERENT_NATIVE_VINTAGES_LOCALLY_HELD')
    check(cross[rd,a]['value_status']=='HELD' and sub[rd,a]['value_status']=='FINITE'
          and ch['conditional_subpool']['202105:'+rd][art.TARGET]['primary_partition']['financial_unresolved']==1,
          'CROSS_VINTAGE_PEER_STRICT_HOLD_CONDITIONAL_EXCLUDES')
    altered = dict(normal, rnd=dict(normal['rnd'],currency='USD'))
    check(early.check_native_rd_pair(a,altered)['rnd']['state']=='HELD_UNKNOWN', 'NATIVE_PAIR_CURRENCY_PROOF_REQUIRED')

    # Four-way count qualifications, 3 usable peers, one unknown or true no report.
    unknown = fixture(unknown_eligible=True)
    _,_,counts,ledger=run(unknown)
    rank_key='HISTORY:201905'
    u=counts['conditional_subpool']['202105:'+mean][rank_key]
    check(u['primary_partition']['financial_unresolved']==1 and u['usable_over_eligible_exact']=='3/4'
          and u['additional_coverage_threshold'] is None, 'UNKNOWN_PEER_COUNT_AND_EXACT_COVERAGE')
    unknown.certify({d:dict(locator='ARTIFICIAL_FULL_COVERAGE',complete_native_and_temporal_domain=True)})
    _,_,counts,_=run(unknown)
    null=counts['conditional_subpool']['202105:'+mean][rank_key]
    check(null['primary_partition']['true_source_null']==1 and null['primary_partition']['financial_unresolved']==0
          and null['usable_over_eligible_exact']=='3/4', 'PROVEN_NO_LAG_REPORT_SEPARATE_FROM_UNKNOWN')
    compound=fixture()
    compound.rows[b][rp][-1]['fact']['rnd']=Decimal(0)
    compound.rows[c][rp][-1]['quality']['rnd']=5
    compound.rows[c][rp][-1]['fact']['rnd']=None
    _,_,counts,_=run(compound)
    cc=counts['conditional_subpool']['202105:'+rd][art.TARGET]
    check(cc['primary_partition']['known_nonpositive']==1 and
          cc['primary_partition']['known_rejected']==1 and cc['primary_partition']['usable']==1
          and cc['overlapping_provenance_counts']['KNOWN_NONPOSITIVE:rnd']==1 and
          sum(cc['primary_partition'].values())==4, 'MUTUALLY_EXCLUSIVE_RD_NONPOSITIVE_REJECTED_AND_USABLE')

    # Same positive top-bin report. A missing old lagX is a known absence,
    # whereas an unresolved old required lagX must hold the coefficient outright.
    lag_rp=date(2018,11,30)
    def simulated_lag(state,reason):
        p=fixture()
        report=p.report
        def switch(key,sid,period,field):
            cell=report(key,sid,period,field)
            if key==art.TARGET and sid==a and period==lag_rp and field=='rnd':
                return dict(cell,state=state,reason=reason,value=None)
            return cell
        p.report=switch
        return p

    _, g, _, ledger = run(simulated_lag('SOURCE_MISSING','EXPLICIT_SOURCE_NULL'))
    target=next(x for x in ledger if x['kind']=='RD_TARGET_OUTCOME' and x['security_id']==a)
    check(g[rd,a]['value_status']=='FINITE' and target['gammas'][0]['frequency']=='7/8',
          'TRUE_NULL_LAGX_FALSE_IN_EXISTING_FREQUENCY_MASK')
    s,g,_,ledger=run(simulated_lag('HELD_UNKNOWN','FIXTURE_UNRESOLVED_REQUIRED_LAGX'))
    target=next(x for x in ledger if x['kind']=='RD_TARGET_OUTCOME' and x['security_id']==a)
    check(s[rd,a]['value_status']=='HELD' and g[rd,a]['value_status']=='HELD' and
          target['gammas'][0]['state']=='HELD_REQUIRED_RAW_WINDOW_INPUT'
          and 'frequency' not in target['gammas'][0],
          'UNRESOLVED_NEEDED_LAGX_HELD_BEFORE_FALSE_OR_FREQUENCY')

    # Independent last-eight oracle. Older valid annual pairs must not refill.
    rd_numeric=math.k.rd_case.__globals__['rd']
    xs=list(map(Decimal,range(1,11)))
    ys=[Decimal(x) if x else None for x in (1,2,3,4,0,6,0,8,0,10)]
    assert sum(y is not None for y in ys[-8:])==5
    got=rd_numeric.solve_window(xs[-8:],ys[-8:])
    check(got['state']=='SOURCE_NULL_LT6_VALID_PAIRS' and got['n']==5, 'LAST_EIGHT_POSITIONS_BEFORE_PAIRDROP_MIN6')
    qcut=math.k.rd_cohort.__globals__['pd'].qcut
    for values in ([1],[1,1],[1,1,1]):
        labels=qcut(values,q=3,labels=False,duplicates='drop')+1
        check(not any(x==3 for x in labels),'DEGENERATE_QCUT_NO_FORCED_THIRD_'+str(values))
    check(max(qcut([1,2],q=3,labels=False,duplicates='drop')+1)==3,
          'TWO_DISTINCT_VALUES_CAN_HAVE_THIRD_BIN_NO_ARBITRARY_N3')
    out=dict(status='D87_ARTIFICIAL_ONLY_PASS',pid=os.getpid(),checks=checks,observed=artifacts,
             frozen_production_keys_per_arm=len(plan['target_keys']),declared_nodes=len(readset['nodes']),
             real_prepared_body_reads=0,effect_calls=0)
    with dest.open('x') as f:json.dump(out,f,ensure_ascii=False,indent=2);f.write('\n')
    print(out['status'],out['pid'],len(checks),flush=True)


if __name__=='__main__':
    main(Path(sys.argv[1]))
