"""Three-field ARY supply shared by both History2 definitions."""
from collections import defaultdict
from datetime import date, datetime

from prepare_history import ARY_FIELDS, ORD, require


def aware(value):
    v=datetime.fromisoformat(value) if isinstance(value,str) else value
    require(v is not None and v.utcoffset() is not None,'aware own financial cutoff')
    return v


def month_index(value):
    if type(value) is date:
        return value.year*12+value.month-1
    require(len(value)==6 and value.isdecimal(),'canonical YYYYMM')
    a=date(int(value[:4]),int(value[4:]),1)
    return month_index(a)


def role_window(node, rank_lag=None):
    month=month_index(node['key'].split(':')[-1])
    if rank_lag is not None:
        require(month_index(rank_lag['key'].split(':')[-1])==month-12
            and aware(rank_lag['asof_at'])<=aware(node['asof_at']),'history lag must be own prior cutoff')
    return month


def identity_and_clocks(pa, D57, D60, tape, market_calendar, identity_evidence, ticker_routes,
                        notice_candidates, *, origin):
    """Reuse D57 direct evidence and D60 report-scoped uncertainty."""
    facts,quality,keys=tape
    ids=set(identity_evidence)
    reference_by_label=defaultdict(set)
    for sid,claims in ticker_routes.items():
        require(sid in ids,'unknown requested class')
        for t in claims['tickers']:
            reference_by_label[t].add(sid)
    locators=[]
    clocks=[]
    days,closes=market_calendar
    by_s=defaultdict(list)
    by_candidate=defaultdict(list)
    for notice in notice_candidates:
        sid=notice['snapshot_notice_native_id']
        line=notice['source_csv_record_number']
        if sid:
            by_s[sid].append(notice)
        for pid in set(notice['candidate_security_ids']):
            by_candidate[pid].append(notice)
    exact={}
    for f,q,k in zip(facts.to_pylist(),quality.to_pylist(),keys.to_pylist(),strict=True):
        require(f[ORD]==q[ORD]==k[ORD],'scoped tape physical mismatch')
        decoded=D60.native_code(f['native_security_id'])
        aliases=reference_by_label.get(k['k0'],set())|reference_by_label.get(f['ticker'],set())
        requested=aliases|({decoded} if decoded in ids else set())
        compact_refs={}
        for pid in requested:
            for n in by_candidate[pid]:
                compact_refs[n['source_csv_record_number']]=n
        for n in by_s[decoded]:
            compact_refs[n['source_csv_record_number']]=n
        locator={**{f'k{i}':k[f'k{i}'] for i in range(4)},
                 ORD:k[ORD],'candidate_security_ids':sorted(requested)}
        e=D57.identity_report(f,q,locator,identity_evidence,
                              list(compact_refs.values()),days,closes)
        # K-side raw text and fact-side independent typed context must agree.
        require(e['source_key_context_equal']==k['source_key_context_equal'],
                'archive key provenance disagrees')
        e['origin']=origin
        locators.append(e)
        t=e['research_assumed_available_at']
        clocks.append({ORD:k[ORD],'research_assumed_available_at':aware(t) if t else None,
            'actual_published_at':None,'actual_available_at':None,
            'availability_model_status':e['availability_model_status']})
    schema=pa.schema([(ORD,pa.int64()),('research_assumed_available_at',pa.timestamp('us',tz='UTC')),
       ('actual_published_at',pa.timestamp('us',tz='UTC')),('actual_available_at',pa.timestamp('us',tz='UTC')),
       ('availability_model_status',pa.string())])
    indexed,diagnostic=D60.bind_tables(facts,quality,pa.Table.from_pylist(clocks,schema=schema),
                                      locators,market_calendar,origin=origin)
    return {k:v for k,v in indexed.items() if k[1]=='ARY'},diagnostic,locators


def visible_input(D60, selector, rows, node, field, exact_notices, scope_notices):
    require(field in ARY_FIELDS and node['actual_published_at'] is None,'approved input field or availability')
    unit={'normalized_unit':'currency','consumer_scale_power10':0,'currency_basis':D60.DECIMAL_BASIS}
    v=D60.visible_field(rows,field,unit,aware(node['asof_at']),selector,exact_notices,scope_notices)
    return dict(v,source_node=node['key'],cutoff=node['asof_at'],
       amount_role='OFFICIAL_USD_SCALE_0' if field=='revenueusd' else 'NATIVE_SAME_REPORT_CURRENCY_SCALE_0')


def carrier_keys(report_periods,node):
    """Select candidate report identities only. Availability/validity bound separately."""
    p=role_window(node)
    return tuple(sorted(r for r in set(report_periods) if 6<=p-month_index(r)<=17))


def cohort_month(report_period):
    p=month_index(report_period)+6
    return f'{p//12:04d}{p%12+1:02d}'


def input_coverage(eligible,archive_proofs,locators):
    """Missing preparation data is not evidence of a source-null annual field."""
    result={}
    touched={c['requested_native_id'] for e in locators for c in e['candidate_native_states']}
    for sid in eligible:
        proof=archive_proofs.get(sid)
        state='HELD_UNPROVED_ARY_HISTORY'
        if proof and proof['complete_native_and_temporal_domain'] is True:
            state='VISIBLE_VINTAGES_REQUIRE_OWN_ASOF' if sid in touched else 'SOURCE_NULL_PROVEN_NO_ARY_ARCHIVE_ROWS'
        result[sid]=state
    return result
