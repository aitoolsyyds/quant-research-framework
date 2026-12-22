"""Enumerate the four-anchor dependency nodes from calendars and frozen code metadata."""
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path
import argparse
import csv
import gzip
import hashlib
import io
import json
import os
import resource
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
BOARD = BASE.parents[1]
CTL = BOARD / '中控/新中控接手_2026-12-01'
A60 = BASE / 'A_试点网格与物理读集_v60'
A66 = BASE / 'A_正式月度61网格与列式原型_v66'
D62 = BASE / 'D_剩余39真实供给与共享读集_v62'
ENGINE = BASE.parent / 'C_程序规则/delayed_universe_v1'
XNAS = ZoneInfo('America/New_York')
MIB = 1 << 20
PERIODS = ('201001', '201801', '202012', '202512')
CONTROL = {}
STAT = {}


def hash_bytes(raw):
    return hashlib.sha256(raw).hexdigest()


def json_file(path):
    return json.loads(control(path))


def get_pin(path, expected=None):
    path = Path(path).resolve()
    stat = path.stat()
    pin = dict(path=str(path), bytes=stat.st_size, mtime_ns=stat.st_mtime_ns)
    if expected:
        if expected['bytes'] != pin['bytes'] or (
                'mtime_ns' in expected and expected['mtime_ns'] != pin['mtime_ns']):
            raise ValueError(f'pinned source stat mismatch: {path}')
        pin['sha256'] = expected['sha256']
    STAT[str(path)] = pin
    return pin


def control(path, expected=None):
    path = Path(path).resolve()
    if str(path) in CONTROL:
        raise ValueError(f'repeated control read: {path}')
    pin = get_pin(path, expected)
    cap = 32 * MIB - sum(r['bytes'] for r in CONTROL.values())
    if pin['bytes'] > cap:
        raise ValueError('metadata control cap')
    with path.open('rb') as source:
        raw = source.read(pin['bytes'] + 1)
    if len(raw) != pin['bytes'] or path.stat().st_mtime_ns != pin['mtime_ns']:
        raise ValueError(f'changed metadata input: {path}')
    digest = hash_bytes(raw)
    if expected and digest != expected['sha256']:
        raise ValueError(f'changed metadata SHA: {path}')
    pin['sha256'] = digest
    CONTROL[str(path)] = pin
    return raw


def clock(text):
    stamp = datetime.fromisoformat(text)
    if stamp.utcoffset() is None:
        raise ValueError('aware clock required')
    return stamp


def month_index(period):
    v = date(int(period[:4]), int(period[4:]), 1)
    return 12 * v.year + v.month - 1


def label(index):
    return f'{index//12:04d}{index%12+1:02d}'


class Sessions:
    def __init__(self, rows):
        self.days = [r['session_date'] for r in rows]
        self.closes = [clock(r['close']) for r in rows]
        if self.days != sorted(set(self.days)) or any(
                local.date().isoformat() != day
                for day, stamp in zip(self.days, self.closes)
                for local in [stamp.astimezone(XNAS)]):
            raise ValueError('incorrect XNAS session index')
        self.index = {d: i for i, d in enumerate(self.days)}
        self.month_end = {d.replace('-', '')[:6]: i for i, d in enumerate(self.days)}

    def at(self, i):
        if not 0 <= i < len(self.days):
            raise ValueError('missing required preceding/following session')
        return self.days[i], self.closes[i]

    def monthly(self, p):
        i = self.month_end[p]
        d, close = self.at(i)
        next_day, next_close = self.at(i + 1)
        return d, close, next_day, next_close


def anchor_grid(sessions, a60, a67):
    adopted = {v['period_id']: v for v in a67['periods']}
    out = {}
    for p in PERIODS:
        day, close, next_day, next_close = sessions.monthly(p)
        row = adopted[p]
        score = next_close + timedelta(seconds=1)
        if (row['observation_endpoint'], row['qualification_effective_date_NY'],
            clock(row['proposed_minimum_score_clock'])) != (day, next_day, score):
            raise ValueError('A67 month/date clock mismatch')
        ids = a60['sample_ids'][next_day]
        if len(ids) != len(set(ids)) or len(ids) != 4:
            raise ValueError('expected four unique selected output IDs')
        out[p] = dict(endpoint=day, endpoint_close=close.isoformat(), delayed_date=next_day,
                      score_at=score.isoformat(), selected_native_ids=ids,
                      delayed_eligible_count=row['eligible_security_months'])
    return out


class NodePlan:
    def __init__(self, sessions, anchors):
        self.sessions = sessions
        self.anchors = anchors
        self.nodes = {}
        self.edges = []

    def define(self, key, domain, date_key, observation, asof, known, policy, *, enumerated):
        record = dict(key=key, domain=domain, date_key=date_key, observation=observation,
                      asof_at=asof.isoformat(), known_at_model=known.isoformat() if known else None,
                      policy=policy, is_XNAS_roster=enumerated, actual_published_at=None,
                      actual_available_at=None)
        if key in self.nodes and self.nodes[key] != record:
            raise ValueError(f'inconsistent shared node {key}')
        self.nodes[key] = record
        return key

    def edge(self, anchor, sid, use, node, **facts):
        self.edges.append(dict(anchor=anchor, source=sid, use=use, node=node, **facts))

    def dated(self, day, close=None):
        i = self.sessions.index[day]
        _, sat = self.sessions.at(i)
        close = close or sat
        return self.define('DAY:' + day, 'XNAS_COMMON_NATIVE_V2_1', day, day, close, sat,
                           'C47_NODE_OWN_XNAS_SESSION_CLOSE_CONDITIONAL_DATE_STATE',
                           enumerated=True)

    def monthly_rank(self, p):
        d, close, _, next_close = self.sessions.monthly(p)
        return self.define('HISTORY:' + p, 'XNAS_COMMON_NATIVE_V2_1', d, d, next_close, close,
                           'D24_C68_MONTHEND_MEMBERSHIP_FINANCIAL_ASOF_STRICT_NEXT_CLOSE',
                           enumerated=True)

    def market(self, p):
        d, _, nd, nc = self.sessions.monthly(p)
        return self.define('BETA:' + p, 'NATIVE_FULL_MARKET_REFERENCE_NOT_XNAS_FILTER', d, d, nc, nc,
                           'NATIVE_V2_OWN_MONTH_COMPLETE_CENSUS_LAST_SESSION_NEXT_CLOSE',
                           enumerated=False)

    def delayed(self, p):
        a = self.anchors[p]
        t = clock(a['score_at'])
        return self.define('DELAYED:' + p, 'XNAS_COMMON_NATIVE_V2_1', a['delayed_date'], a['endpoint'], t, t,
                           'A66_A67_FIRST_NEXT_XNAS_SESSION_CLOSE_PLUS_ONE_CONDITIONAL',
                           enumerated=True)


def build(plan, specs, dag):
    daily = {r['source_id']: r for r in dag if r['input_frequency'] == 'daily'}
    exactly = {r['source_id']: r for r in specs if r['source_id'].startswith('FORMULAIC101:')}
    if set(daily) != set(exactly) or len(daily) != 32:
        raise ValueError('exact 32 Formulaic candidates required')
    calculation_days = {}
    other = 'OSAP:2026.10:'
    for p, a in plan.anchors.items():
        i = plan.sessions.index[a['endpoint']]
        target = plan.delayed(p)
        for sid, item in daily.items():
            depth = exactly[sid]['source_window']['complete_daily_rows_under_floor_all_temporal_windows_candidate']
            start, _ = plan.sessions.at(i - depth + 1)
            calculation_days[p, sid] = dict(earliest_price_session=start, latest_price_session=a['endpoint'],
                                            raw_input_rows_upper=depth)
            plan.edge(p,sid,'SELECTED_DELAYED_OUTPUT_ROSTER',target)
            for n in item['nodes']:
                if n.get('pool') != 'COMPLETE_DYNAMIC_REFERENCE_POOL_AT_EACH_EVALUATION_INDEX':
                    continue
                lo, hi = n['evaluation_indices_relative_to_endpoint']
                for off in range(lo, hi + 1):
                    day, _ = plan.sessions.at(i + off)
                    _, available = plan.sessions.at(i + off + 1)
                    plan.edge(p, sid, 'DAILY_RANK_OR_SCALE', plan.dated(day), node_operator=n['operator'],
                              dag_path=n['node_id'], trading_session_offset=off,
                              node_input_ready_at=available.isoformat())
        for src in ('MomRev','MomVol','FirmAge','FirmAgeMom','MeanRankRevGrowth','RDAbility','BetaTailRisk'):
            plan.edge(p,other+src,'SELECTED_DELAYED_OUTPUT_ROSTER',target)
        for src in ('MomRev','MomVol','FirmAgeMom'):
            plan.edge(p,other+src,'MONTHLY_ENDPOINT_FULL_REFERENCE',target)
        m = month_index(p)
        for src in ('MeanRankRevGrowth','RDAbility'):
            plan.edge(p,other+src,'C68_TARGET_ARY_CARRIER_MEMBERSHIP',plan.monthly_rank(p))
        for lag in (12,24,36,48,60):
            rank_month = label(m-lag)
            lag_month = label(m-lag-12)
            rank = plan.monthly_rank(rank_month)
            older = plan.monthly_rank(lag_month)
            if clock(plan.nodes[older]['asof_at']) > clock(plan.nodes[rank]['asof_at']):
                raise ValueError('C68 lag asof after rank')
            plan.edge(p,other+'MeanRankRevGrowth','HISTORICAL_RANK',rank,lag_node=older)
            plan.edge(p,other+'MeanRankRevGrowth','OWN_LAG_ARY_SNAPSHOT',older,rank_node=rank)
        for back in range(12):
            rd = plan.monthly_rank(label(m-back))
            plan.edge(p,other+'RDAbility','POSSIBLE_RELEASE_PLUS6_COHORT',rd,
                      guard='Resolve actual target ARY carrier later at its asof; no late recohort.')
        for mi in range(month_index('199712'), m + 1):
            plan.edge(p,other+'BetaTailRisk','POSSIBLE_OWN_MARKET_MONTH',plan.market(label(mi)),
                      guard='Use only months from actual last 120 observed target rows; no calendar-slot fabrication.')
        calculation_days[p,other+'MomRev'] = dict(monthly_point_first=label(m-37),
            monthly_point_last=label(m-1), monthly_point_ranges=[[label(m-37),label(m-13)],[label(m-6),label(m-1)]])
        calculation_days[p,other+'MomVol'] = dict(monthly_point_first=label(m-6),monthly_point_last=label(m-1),
            monthly_volume_first=label(m-5),monthly_volume_last=p,observation_origin='199712')
        calculation_days[p,other+'FirmAge'] = dict(observation_origin='199712',asof_month=p)
        calculation_days[p,other+'FirmAgeMom'] = dict(observation_origin='199712',asof_month=p,
                                                      return_prior_month_for_t_minus_5=label(m-6))
    return [dict(anchor=p, source=s, **d) for (p,s),d in sorted(calculation_days.items())]


def manifest_pin(root, manifest, name):
    entry = next(r for r in manifest['files'] if r['relative_path'] == name)
    return get_pin(root / name, entry)


def plan_reads(key_plan, a60m, a66m, canonical, source_receipt):
    raw = []
    opened = {r['path']: r for r in source_receipt['all_metadata_sources']}
    for prior in key_plan['qualification_metadata']:
        expected = opened[prior['path']]
        if (expected['sha256'], expected['bytes']) != (prior['sha256'], prior['bytes']):
            raise ValueError('A60 prebody/native read discrepancy')
        raw.append(dict(get_pin(prior['path'],expected),
                        fields=(prior['projected_fields'] or ['ticker (JSON array for chain issue tests)'])))
    original = sum(r['bytes'] for r in raw)
    if sorted(Path(x['path']).name for x in raw) != sorted(
            ['security_master_native.csv','exchange_intervals_vendor_reconstruction.csv',
             'sic_intervals_vendor_reconstruction.csv','listing_life_boundaries.csv',
             'exchange_chain_issues.json','sic_chain_issues.json','paired_historical_events.csv']):
        raise ValueError('unknown source requested by qualification engine')
    inputs = {
        'compressed_prepared_intervals':manifest_pin(A60,a60m,'qualification_projected_owned.json.gz'),
        'independent_monthly_anchor_bits':manifest_pin(A66,a66m,'eligibility_axes.npz'),
        'canonical_v2_1':CONTROL[canonical],
        'calendar':CONTROL[key_plan['calendar']['path']],
        'engine':CONTROL[str(ENGINE/'universe.py')],
        'predicate':CONTROL[str(ENGINE/'legacy_v2_rule.py')],
    }
    table_bytes = sum(inputs[k]['bytes'] for k in
                      ['compressed_prepared_intervals','independent_monthly_anchor_bits'])
    return {
        'status':'EXACT_PREPARED_INPUT_SET_REAL_ELIGIBILITY_PAYLOAD_UNOPENED',
        'files_once':inputs, 'prepared_payload_exact_bytes':table_bytes,
        'prepared_stream_cap_bytes':table_bytes, 'planned_source_footer_bytes':0,
        'original_qualification_source_opens':0,
        'max_prepared_intervals_inflated_bytes':32 * MIB,
        'future_caps':{'control':32*MIB,'source_footer':4*MIB,'rss':1024*MIB,'new_output':16*MIB,'threads':2},
        'engine_source_reference_only':raw, 'raw_fulltext_fallback_bytes_NOT_PLANNED':original,
        'fallback_next_session_key_comparator_NOT_PLANNED':{
            'source':get_pin(key_plan['qual_parquet']['path'],key_plan['qual_parquet']),
            'footer_observed_by_A60':key_plan['footer'],
            'columns':key_plan['columns'],
            'groups':key_plan['rowgroups'],
            'projected_column_bytes':sum(r['total_compressed_bytes'] for r in key_plan['rowgroups'])},
        'no_quote_financial_raw_events_or_labels':True,
        'proof':'A60 owned projection is a manifested member with physical CSV lines and A60 original source bindings. A66 independent compact qualification axes are used only for eight date-state cross-checks. Exact daily rank and extra historical reference dates use frozen query_at over the full 21052 class master.'}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--out', type=Path, required=True)
    args = p.parse_args()
    root = args.out.resolve()
    if root.parent != HERE or root.exists():
        raise ValueError('use a new child of D63')
    d62 = json_file(D62/'run/grids_and_authority.json')
    a60m = json_file(A60/'delivery_manifest.json')
    a66m = json_file(A66/'delivery_manifest.json')
    a60 = json_file(A60/'grid_and_counts.json')
    a67 = json_file(BASE/'A_正式月度61精确预热物理计划_v67/qualification_scoring_clock_profile.json')
    key_plan = json_file(A60/'exact_key_readset_prebody.json')
    real_receipt = json_file(A60/'source_read_receipt.json')
    adopted = json_file(CTL/'D62剩余39数据角色与读集计划中控限定验收_v1.json')
    a70 = json_file(CTL/'A70月度61真实校准独立中控限定验收_v1.json')
    cross = json_file(CTL/'当前跨日期接口验收索引_v1.json')
    d62m = json_file(D62/'delivery_manifest.json')
    if CONTROL[str(D62/'delivery_manifest.json')]['sha256'] != adopted['manifest_sha256']:
        raise ValueError('D62 manifest mismatch')
    checks = {'DYNAMIC34_AGEFAM2':'D_月龄缺观测时钟修复_v53',
              'HISTORY2_BETA1':'C_A64历史排名滞后时点修复_v68'}
    if any(x['code'] != checks[x['family']] for x in cross['entries'] if x['family'] in checks):
        raise ValueError('cross-date adoption drift')
    v2 = BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json'
    bound = json_file(ENGINE/'input_bindings.json')
    canonical = json.loads(control(v2,bound[str(v2)]))
    calpath = canonical['calendar']['path']
    sched = gzip.decompress(control(calpath, a60['calendar_pin']))
    sessions = Sessions(list(csv.DictReader(io.StringIO(sched.decode('utf-8')))))
    anchors = anchor_grid(sessions,a60,a67)
    if any(anchors[x['period_id']]['selected_native_ids'] !=
           [int(v.split(':')[1]) for v in x['sample_output_ids']] for x in d62['optional_pilot']['targets']):
        raise ValueError('D62 pilot output IDs changed')
    specs = json_file(BASE/'C_横截面34共享上下文_v36/exact34_specs.json')
    dag = json_file(BASE/'C_横截面34共享上下文_v36/dag34.json')
    for pin in [ENGINE/'universe.py',ENGINE/'legacy_v2_rule.py',
                BASE/'D_月龄缺观测时钟修复_v53/adapter.py',
                BASE/'C_A64历史排名滞后时点修复_v68/adapter.py',
                BASE/'C_横截面34共享上下文_v36/component.py',
                BASE/'C_横截面时钟缓存修复_v38/component.py',
                BASE/'C_Formulaic历史价格变化率八项_v6/kernels.py',
                BASE/'C_横截面时序组合计算_v2/operators.py',
                BASE/'C_Formulaic九项横截面组合_v4/operators.py',
                BASE/'C_Formulaic五项时序计算_v3/operators.py',
                BASE/'C_REAL动态截面34接入_v47/loaders.py',
                BASE/'D_收入研发真实计算runner_v24/run.py',
                BASE/'D_历史截面均秩与RD两项共享上下文_v38/component.py',
                BASE/'D_Beta全范围实际runner_v27/entry.py']:
        control(pin)
    plan = NodePlan(sessions,anchors)
    temporal = build(plan,specs,dag)
    reads = plan_reads(key_plan,a60m,a66m,str(v2),real_receipt)
    rms = Counter(x.split(':',1)[0] for x in plan.nodes)
    output = dict(status='FOUR_ANCHOR_REFERENCE_DATETIME_PLAN_ONLY', anchors=anchors,
        source_count=39, output_security_periods=16, output_distinct_ids=len(set(
            n for a in anchors.values() for n in a['selected_native_ids'])), intended_output_keys=624,
        formal_output_schedule='PENDING_NAMED_CONFIGURATION_2010_2025_NO_ALL_DAYS_ADOPTION',
        anchor_only_daily_output_note='Daily input and daily rank nodes follow XNAS sessions. Four output anchors are merely this trial schedule.',
        code_profiles=checks, A70_calibration_acceptance=a70['status'],
        node_counts=dict(rms), direct_node_use_counts=dict(Counter(e['use'] for e in plan.edges)),
        unique_XNAS_state_dates=len({n['date_key'] for n in plan.nodes.values() if n['is_XNAS_roster']}),
        nodes=sorted(plan.nodes.values(),key=lambda x:x['key']),
        edges=plan.edges, necessary_price_intervals=temporal,
        dependency_note='DAG dates are exact static dated dependency requests under accepted PROJECT code. History fiscal release cohorts and Beta market months are potential until true asof carrier/observed-row selection; never consume entire envelope as model observations.')
    receipt = dict(status='PASS_METADATA_AND_CALENDAR_ONLY',pid=os.getpid(),native_clock=datetime.now().astimezone().isoformat(),
        control_pins=CONTROL, stable_stat_pins=STAT, control_bytes=sum(x['bytes'] for x in CONTROL.values()),
        qualification_input_bytes=0, footer_bytes=0, quote_financial_values=0, formula_calls=0, labels=0,
        rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    root.mkdir()
    for name,doc in [('nodes.json',output),('prepared_readset.json',reads),('metadata_receipt.json',receipt)]:
        (root/name).write_text(json.dumps(doc,ensure_ascii=False,indent=1)+'\n')
    print(json.dumps(dict(pid=os.getpid(),nodes=rms,xnas_dates=output['unique_XNAS_state_dates'],
        edges=len(plan.edges),prepared_next=reads['prepared_payload_exact_bytes'],control=receipt['control_bytes'],
        qualification_body=0,footer=0,rss=receipt['rss_bytes']),ensure_ascii=False),flush=True)


if __name__ == '__main__':
    main()
