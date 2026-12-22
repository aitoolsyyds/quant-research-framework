"""C81 independent scope and artificial boundary checks. No REAL reader entrypoint."""
import csv
from datetime import datetime, timedelta
import gzip
import hashlib
import io
import json
from pathlib import Path
import os
import platform
import resource
import sys
import time
from collections import Counter

for k in ('OPENBLAS_NUM_THREADS', 'VECLIB_MAXIMUM_THREADS', 'OMP_NUM_THREADS', 'MKL_NUM_THREADS', 'NUMEXPR_NUM_THREADS'):
    os.environ[k] = '2'
import numpy as np
from materialize import file_once
from qualification import Qualification, bind_engine, checked_history_edge
import test_artificial as fixture_code

HERE = Path(__file__).resolve().parent
P = HERE.parent
D = P / 'D_四锚点参考节点与资格供给_v63'
PIN = '2e69afd8e3ddb33db3174e232ebb19d255e23cbad3e716dcc5579b68273a7e8a'
ANCHORS = ('201001', '201801', '202012', '202512')
DOMAIN = 'XNAS_COMMON_NATIVE_V2_1'
DELAYED = 'A66_A67_FIRST_NEXT_XNAS_SESSION_CLOSE_PLUS_ONE_CONDITIONAL'
OUT = {'read_ledger': [], 'checks': [], 'findings': []}


def digest(b):
    return hashlib.sha256(b).hexdigest()


def read(path, sha=None, size=None):
    before = path.stat()
    if sum(row['bytes'] for row in OUT['read_ledger']) + before.st_size > 32 * 2**20:
        raise ValueError('logical control cap')
    b = path.read_bytes()
    after = path.stat()
    got = digest(b)
    OUT['read_ledger'].append(dict(path=str(path), bytes=len(b), sha256=got))
    assert (before.st_size, before.st_mtime_ns) == (len(b), after.st_mtime_ns)
    assert sha is None or got == sha, path
    assert size is None or len(b) == size, path
    return b


def check(name, passed, observed=None, *, issue=False):
    row = dict(check=name, passed=bool(passed))
    if observed is not None:
        row['observed'] = observed
    OUT['checks'].append(row)
    if issue and not passed:
        OUT['findings'].append(row)
    if not passed and not issue:
        raise AssertionError(row)


def response(fn):
    try:
        r = fn()
    except (ValueError, KeyError) as e:
        return dict(rejected=True, error=str(e))
    return {k:r[k] for k in ('roster_consumable', 'reason', 'eligible', 'unknown')}


def shifted(period, n):
    y, m = int(period[:4]), int(period[4:])
    y, m = divmod(y * 12 + m - 1 + n, 12)
    return f'{y:04}{m+1:02}'


def t(value):
    return datetime.fromisoformat(value)


def verify_plan(plan, cal, specs, dag):
    periods = {}
    dates = []
    times = {}
    for row in csv.DictReader(io.StringIO(gzip.decompress(cal).decode())):
        date = row['session_date']
        periods[date[:7].replace('-', '')] = date
        dates.append(date)
        times[date] = t(row['close'])
    rank_ranges = {
        row['source_id']: [n for n in row['nodes'] if n.get('pool') == 'COMPLETE_DYNAMIC_REFERENCE_POOL_AT_EACH_EVALUATION_INDEX']
        for row in dag if row['input_frequency'] == 'daily'
    }
    nodes = {n['key']:n for n in plan['nodes']}
    check('unique_node_keys', len(nodes) == len(plan['nodes']))
    check('39_sources_32_daily_formulas', len(rank_ranges) == 32 and
          len({e['source'] for e in plan['edges']}) == 39)
    depths = {r['source_id']:r['source_window']['complete_daily_rows_under_floor_all_temporal_windows_candidate']
              for r in specs if r['source_id'] in rank_ranges}
    expected_rank, rank_dates, hist_months = Counter(), set(), set()
    history_rank_edges, lag_edges, rd_edges, beta_edges = set(), set(), set(), set()
    delay_dates, output_ids = set(), set()
    price_plan = {(r['anchor'],r['source']):r for r in plan['necessary_price_intervals'] if r['source'] in rank_ranges}
    histories = {m for m in (shifted('199712', i) for i in range(337))}
    for period in ANCHORS:
        a = plan['anchors'][period]
        month_end = periods[period]
        idx = dates.index(month_end)
        next_day = dates[idx + 1]
        delay_dates.add(next_day)
        output_ids.update(a['selected_native_ids'])
        score = times[next_day] + timedelta(seconds=1)
        n = nodes['DELAYED:' + period]
        assert a['endpoint'] == month_end and a['delayed_date'] == next_day and t(a['score_at']) == score
        assert n['date_key'] == next_day and n['observation'] == month_end and n['policy'] == DELAYED
        assert t(n['asof_at']) == t(n['known_at_model']) == score and len(set(a['selected_native_ids'])) == 4
        for sid, box in rank_ranges.items():
            depth = depths[sid]
            interval = price_plan[(period, sid)]
            assert (interval['earliest_price_session'], interval['latest_price_session'], interval['raw_input_rows_upper']) == (
                dates[idx - depth + 1], month_end, depth)
            for signature in box:
                lo, hi = signature['evaluation_indices_relative_to_endpoint']
                for off in range(lo, hi+1):
                    day = dates[idx+off]
                    next_close = times[dates[idx+off+1]]
                    rank_dates.add(day)
                    expected_rank[(period, sid, signature['node_id'], signature['operator'], off,'DAY:'+day,next_close)] += 1
        for year_shift in range(1,6):
            when = shifted(period, -12 * year_shift)
            lag = shifted(when, -12)
            hist_months.update((when, lag))
            history_rank_edges.add((period,'HISTORY:'+when,'HISTORY:'+lag))
            lag_edges.add((period,'HISTORY:'+lag,'HISTORY:'+when))
        for month_shift in range(12):
            carrier = shifted(period, -month_shift)
            hist_months.add(carrier)
            rd_edges.add((period,'HISTORY:'+carrier))
        beta_edges.update((period,'BETA:'+m) for m in histories if m <= period)
    got = Counter((e['anchor'], e['source'], e['dag_path'], e['node_operator'], e['trading_session_offset'], e['node'], t(e['node_input_ready_at']))
                  for e in plan['edges'] if e['use'] == 'DAILY_RANK_OR_SCALE')
    check('exact_40_daily_rank_dates_and_all_own_session_edges', len(rank_dates) == 40 and got == expected_rank)
    check('128_daily_price_intervals_and_019_raw_closes', len(price_plan) == 128 and
          len({251 for p in ANCHORS if price_plan[p,'FORMULAIC101:019']['raw_input_rows_upper']==251}) == 1
          and all(price_plan[p,'FORMULAIC101:019']['raw_input_rows_upper'] == 250 + 1 for p in ANCHORS))
    uses = lambda label: [e for e in plan['edges'] if e['use'] == label]
    check('five_annual_ranks_and_independent_lag_nodes_per_anchor',
          {(e['anchor'],e['node'],e['lag_node']) for e in uses('HISTORICAL_RANK')} == history_rank_edges and
          {(e['anchor'],e['node'],e['rank_node']) for e in uses('OWN_LAG_ARY_SNAPSHOT')} == lag_edges and
          len(uses('HISTORICAL_RANK')) == len(uses('OWN_LAG_ARY_SNAPSHOT')) == 20)
    check('twelve_Rd_possible_cohorts_per_anchor', {(e['anchor'],e['node']) for e in uses('POSSIBLE_RELEASE_PLUS6_COHORT')} == rd_edges and len(rd_edges) == 48)
    check('four_ARY_target_carrier_nodes', {(e['anchor'],e['node']) for e in uses('C68_TARGET_ARY_CARRIER_MEMBERSHIP')} ==
          {(p,'HISTORY:'+p) for p in ANCHORS})
    check('all_69_history_months', {k[8:] for k in nodes if k.startswith('HISTORY:')} == hist_months and len(hist_months) == 69)
    check('337_market_months_not_Xnas_membership', {k[5:] for k in nodes if k.startswith('BETA:')} == histories and
          len(uses('POSSIBLE_OWN_MARKET_MONTH')) == len(beta_edges) and
          {(e['anchor'],e['node']) for e in uses('POSSIBLE_OWN_MARKET_MONTH')} == beta_edges)
    check('109_date_census_and_only_four_output_anchors',
          {n['date_key'] for n in nodes.values() if n['is_XNAS_roster']} == rank_dates | delay_dates | {periods[p] for p in hist_months}
          and len(rank_dates | delay_dates | {periods[p] for p in hist_months}) == 109 and len(output_ids) == 14
          and len(uses('SELECTED_DELAYED_OUTPUT_ROSTER')) == 4*39
          and {(e['anchor'],e['node']) for e in uses('SELECTED_DELAYED_OUTPUT_ROSTER')} == {(p,'DELAYED:'+p) for p in ANCHORS}
          and plan['intended_output_keys'] == 4*4*39)
    for n in nodes.values():
        key = n['key']
        date = n['date_key']
        after = times[dates[dates.index(date)+1]]
        assert n['actual_published_at'] is None and n['actual_available_at'] is None
        assert n['is_XNAS_roster'] == (n['domain'] == DOMAIN)
        if key.startswith('DAY:'):
            assert n['observation'] == date == key[4:] and t(n['asof_at']) == t(n['known_at_model']) == times[date]
        elif key.startswith('HISTORY:'):
            assert n['observation'] == date == periods[key[8:]] and t(n['asof_at']) == after and t(n['known_at_model']) == times[date]
        elif key.startswith('BETA:'):
            assert n['observation'] == date == periods[key[5:]] and t(n['asof_at']) == t(n['known_at_model']) == after
    check('450_node_clocks_and_actual_null', len(nodes) == 450)
    check('all_history_lag_asofs_causal', all(t(nodes[lag]['asof_at']) <= t(nodes[rank]['asof_at'])
          for _,rank,lag in history_rank_edges))
    check('all_1878_edges_unique_and_resolved',len(plan['edges']) == 1878 and
          len({json.dumps(e,sort_keys=True) for e in plan['edges']}) == 1878 and all(e['node'] in nodes for e in plan['edges']))
    OUT['scope'] = dict(unique_dates=109,daily_rank_dates=40,historical_months=69,potential_Beta_months=337,
                        edges=len(plan['edges']),daily_price_windows=len(price_plan),output_keys=624,
                        unique_target_ids=14,first_019_201001=price_plan['201001','FORMULAIC101:019']['earliest_price_session'])


def verify_readback():
    dest = HERE/'artificial_run'
    result = json.loads(read(dest/'test_result.json'))
    index = json.loads(read(dest/'index.json'))
    raw = read(dest/'rosters.npz')
    with np.load(io.BytesIO(raw), allow_pickle=False) as r:
        check('D63_21_original_checks_replayed', len(result['checks']) == 21 and result['status'] == 'PASS_ARTIFICIAL_INPUT_ONLY')
        check('all_42104_serialized_candidate_slots', r['state'].shape == (2,21052) and
              r['date'].tolist() == ['2019-12-31','2020-01-02'] and np.array_equal(r['native'],np.arange(1,21053))
              and np.all(r['state'][:,[1,3]]==1) and np.all(r['state'][:,[2,4]]==2)
              and np.all(np.count_nonzero(r['state']==0,axis=1)==21048))
        reasons = set(index['reason_codes'].values())
        check('binary_reason_locators_and_transition_readback',
              r['reason'].shape == r['life_line'].shape == r['exchange_line'].shape == r['sic_line'].shape == (2,21052)
              and set(np.unique(r['reason']).tolist()) <= reasons
              and r['master_line'].tolist() == list(range(2,21054)) and np.array_equal(r['life_line'][0],r['master_line'])
              and tuple(r['exchange_line'][0,:5]) == (2, 4, 0, 5, 6)
              and r['transition_packbits'].shape == (2,2632)
              and index['actual_published_at'] is None and index['actual_available_at'] is None
              and digest(raw) == result['materialization']['roster_sha256'])
    OUT['original_artificial_replay'] = result


def verify_api(plan, engines):
    canonical, packet, cal, raw, rows = fixture_code.fixture()
    # Real path strings are only recorded; no original body is consulted.
    audited_reads = []
    watch = set(OUT['original_source_paths_metadata'])
    def audit(event, args):
        if event != 'open' or not isinstance(args[0],(str,bytes)):
            return
        name = os.fsdecode(args[0])
        if (name.startswith(fixture_code.BASE) or name in watch or
                Path(name).name in raw or Path(name).name == 'stocks.parquet'):
            audited_reads.append(name)
            raise AssertionError('unexpected original evidence body open')
    sys.addaudithook(audit)
    q = Qualification(bind_engine(*engines, fixture_code.CANON, canonical, packet, cal, raw),
                      origin='ARTIFICIAL', source_pins=raw)
    base = '2020-01-02'
    nxt = '2020-01-03'
    close = nxt+'T21:00:00+00:00'
    plus = nxt+'T21:00:01+00:00'
    ref = dict(key='DAY:'+base, domain=DOMAIN, date_key=base, observation=base, is_XNAS_roster=True,
               policy='C47_NODE_OWN_XNAS_SESSION_CLOSE_CONDITIONAL_DATE_STATE',
               asof_at=base+'T21:00:00+00:00', known_at_model=base+'T21:00:00+00:00')
    target = dict(ref, key='DELAYED:202001', date_key=nxt, observation=base, policy=DELAYED,
                  asof_at=plus,known_at_model=plus)
    f = q.query_state(base)
    p = response(lambda:q.for_node(ref,frame=f))
    n = response(lambda:q.for_node(target))
    check('independent_target_member_changes_do_not_change_earlier_reference',
          p == dict(roster_consumable=True,reason=None,eligible=[2,4],unknown=[3,5]) and
          n == dict(roster_consumable=True,reason=None,eligible=[1,4],unknown=[3,5]))
    check('unknown_is_not_excluded_and_target_subset_is_not_reference_denominator',p['unknown']==[3,5] and p['eligible']!=[4])
    for label,bad in [('missing',f.iloc[:-1]),('duplicate',f.assign(permaticker=f.permaticker.where(f.permaticker!=2,1))),
                      ('wrong_date',q.query_state(nxt))]:
        check('reject_prepared_'+label, response(lambda:q.for_node(ref,frame=bad)).get('rejected',False))
    original_master = q.backend.master
    try:
        q.backend.master = original_master[:-1]
        try:
            Qualification(q.backend,origin='REAL',source_pins=raw)
        except ValueError as e:
            check('real_namespace_one_missing_rejected','21052' in str(e))
        else:
            raise AssertionError('undetected real namespace shortfall')
        q.backend.master = [original_master[0],*original_master[:-1]]
        try:
            Qualification(q.backend,origin='ARTIFICIAL',source_pins=raw)
        except ValueError as e:
            check('duplicate_namespace_rejected','namespace' in str(e))
        else:
            raise AssertionError('undetected duplicate')
    finally:
        q.backend.master = original_master
    for desc,node,asof,reason in [
        ('at_close_not_one_second',target,close,'HELD_FUTURE_QUALIFICATION_CLOCK'),
        ('backdate_under_known_policy',dict(target,known_at_model=close),None,'HELD_QUALIFICATION_CLOCK_BEFORE_POLICY'),
        ('intraday_not_proven',dict(target,known_at_model=nxt+'T15:00:00+00:00'),None,'HELD_QUALIFICATION_CLOCK_BEFORE_POLICY'),
        ('unknown_model_clock',dict(target,known_at_model=None),None,'HELD_UNKNOWN_QUALIFICATION_CLOCK')]:
        got=response(lambda:q.for_node(node,consumer_asof=asof))
        check(desc,not got['roster_consumable'] and got['reason']==reason,got)
    check('actual_publication_cannot_be_asserted',response(lambda:q.for_node(dict(target,actual_published_at=plus))).get('rejected',False))
    check('Beta_does_not_accept_XNAS_roster',response(lambda:q.for_node(dict(target,domain='NATIVE_FULL_MARKET_REFERENCE_NOT_XNAS_FILTER'))).get('rejected',False))
    check('late_lag_rejected_and_same_instant_offset_allowed',
          checked_history_edge(ref,target)=='HELD_LAG_SNAPSHOT_AFTER_RANK_ASOF'
          and checked_history_edge(ref,dict(ref,asof_at='2020-01-03T02:30:00+05:30')) is None)
    incomplete = dict(packet,tables={k:v for k,v in packet['tables'].items() if k != fixture_code.EXCHANGE})
    try:
        bind_engine(*engines,fixture_code.CANON,canonical,incomplete,cal,raw)
    except ValueError as e:
        check('missing_supplied_table_fails_instead_of_claiming_source_unknown','incomplete' in str(e))
    else:
        raise AssertionError('missing prepared table admitted')
    unknown_policy = dict(target,policy='TYPO_UNSUPPORTED_SCOPE',known_at_model=close,asof_at=close)
    switched_policy = dict(unknown_policy,policy=ref['policy'])
    for name, node in [('D63-POLICY-UNKNOWN',unknown_policy),('D63-POLICY-SWITCHED',switched_policy),
                       ('D63-TARGET-WRONG-OBSERVATION',dict(target,observation='2019-12-31'))]:
        got=response(lambda:q.for_node(node))
        check(name,not got.get('roster_consumable',False),got,issue=True)
    altered=f.copy(deep=True)
    three=altered.permaticker==3
    altered.loc[three,'eligible']=True
    altered.loc[three,'strict_known_at_proven']=True
    altered.loc[three,'label_availability_filters_membership']=True
    got=response(lambda:q.for_node(ref,frame=altered))
    check('D63-INJECTED-SAME-AXIS-UNCHECKED-FRAME',not got.get('roster_consumable',False),got,issue=True)
    check('materializer_fresh_query_guard_rejects_same_invalid_frame',
          backend_rejected(q,ref,altered))
    check('no_frozen_source_body_open',not audited_reads,dict(original_seven=len(watch),body_opens=len(audited_reads)))
    pinpath=HERE/'pin_fixture.txt'
    pinpath.write_bytes(b'fixture\n')
    stat=pinpath.stat()
    pin=dict(path=str(pinpath),bytes=stat.st_size,mtime_ns=stat.st_mtime_ns,sha256=digest(b'fixture\n'))
    ledger=[]
    check('actual_byte_pin_good',file_once(pin,'ARTIFICIAL',ledger)==b'fixture\n' and ledger[0]['exact_match'])
    try:
        file_once(dict(pin,sha256='0'*64),'ARTIFICIAL',[])
    except ValueError as e:
        check('actual_wrong_content_pin_rejects','bytes mismatch' in str(e))
    else:
        raise AssertionError('wrong hash allowed')
    OUT['artificial_pin_ledger']=ledger


def backend_rejected(q,node,frame):
    old=q.backend.query_at
    q.backend.query_at=lambda day:frame
    try:
        return response(lambda:q.for_node(node)).get('rejected',False)
    finally:
        q.backend.query_at=old


def main():
    manifest=json.loads(read(D/'delivery_manifest.json',PIN))
    members=manifest['members']
    for name in ('test_artificial.py','qualification.py','materialize.py','node_plan.py'):
        p=members[name]
        read(HERE/name,p['sha256'],p['bytes'])
    def local(name):
        p=members[name]
        return json.loads(read(D/name,p['sha256'],p['bytes']))
    plan=local('scope/nodes.json')
    pins=local('scope/metadata_receipt.json')['control_pins']
    readset=local('scope/prepared_readset.json')
    def pinned(p):
        p=Path(p).resolve()
        obj=pins[str(p)]
        return read(p,obj['sha256'],obj['bytes'])
    calpin=readset['files_once']['calendar']
    cal=read(Path(calpin['path']),calpin['sha256'],calpin['bytes'])
    basedir=P/'C_横截面34共享上下文_v36'
    specs=json.loads(pinned(basedir/'exact34_specs.json'))
    dag=json.loads(pinned(basedir/'dag34.json'))
    dynamic=pinned(P/'D_月龄缺观测时钟修复_v53/adapter.py').decode()
    hist=pinned(P/'C_A64历史排名滞后时点修复_v68/adapter.py').decode()
    fallback=pinned(P/'C_Formulaic历史价格变化率八项_v6/kernels.py').decode()
    check('source_semantics_250_returns_financial_lags_and_120_observed_rows',
          "self.summ(p,t,250,'returns')" in fallback and "self.get(p,t-1,'close')" in fallback
          and 'm - 12*i for i in range(1, 6)' in hist and 'm <= period][-120:]' in hist
          and 'aware(lag[\'asof_at\']) > aware(node[\'asof_at\'])' in hist and 'p[\'expected_members\']' in dynamic)
    verify_plan(plan,cal,specs,dag)
    compat=tuple(pinned(fixture_code.ENGINE/name) for name in ('universe.py','legacy_v2_rule.py'))
    OUT['original_source_paths_metadata'] = [x['path'] for x in readset['engine_source_reference_only']]
    OUT['planned_prepared_payload_bytes_not_read'] = readset['prepared_payload_exact_bytes']
    check('exact_six_file_inputs_no_original_table_open_planned',len(readset['files_once'])==6 and
          len(OUT['original_source_paths_metadata'])==7 and readset['original_qualification_source_opens']==0)
    # The producer replay independently opens the two selected public Python files again.
    OUT['producer_replay_public_source_repeat_bytes'] = sum(map(len,compat))
    fixture_code.check_artificial()
    verify_readback()
    verify_api(plan,compat)


if __name__=='__main__':
    start=time.monotonic()
    print(f'C81_START PID {os.getpid()}',flush=True)
    rc=0
    try:
        main()
        rc=2 if OUT['findings'] else 0
    except BaseException as e:
        OUT['execution_error']=repr(e)
        rc=1
        raise
    finally:
        peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform=='darwin' else 1024)
        OUT.update(status={0:'PASS',1:'QA_EXECUTION_ERROR',2:'PLANNING_AND_SERIALIZATION_PASS_PUBLIC_API_FINDINGS'}[rc],
                   exit=rc,pid=os.getpid(),elapsed_seconds=time.monotonic()-start,peak_rss_bytes=peak,
                   python=platform.python_version(),numpy=np.__version__,threads=2,
                   controlled_read_bytes=sum(r['bytes'] for r in OUT['read_ledger'])+OUT.get('producer_replay_public_source_repeat_bytes',0),
                   real_qualification_body_opens=0,quote_or_financial_body_opens=0,formula_calls=0,
                   efficacy_calls=0,argv=sys.argv)
        with (HERE/'result.json').open('x') as f:
            json.dump(OUT,f,ensure_ascii=False,indent=2)
        print(f'C81_END PID {os.getpid()} exit {rc} found {len(OUT["findings"])} checks {len(OUT["checks"])} RSS {peak}',flush=True)
    sys.exit(rc)
