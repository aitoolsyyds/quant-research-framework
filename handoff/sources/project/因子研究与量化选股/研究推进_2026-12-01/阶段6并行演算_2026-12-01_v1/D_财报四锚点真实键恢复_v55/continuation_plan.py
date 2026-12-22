"""Prepare the residual footer readset from D55-owned results and accepted metadata."""
from collections import Counter
import hashlib
import json
import os
from pathlib import Path

HERE=Path(__file__).resolve().parent
RUN=HERE/'run_v2'
D52=HERE.parent/'D_财报四锚点供给读集_v52'
A45=HERE.parent/'A_REAL财报162共享输入_v45/exact_fact_quality_plan.json'
METADATA_SHA='87b8442dd459a01f99fc6aa433e7f5badcf0702a0db4f439fea804119dcfe10e'

def load(path):
    return json.loads(path.read_bytes())

def main():
    receipt=load(RUN/'execution.json')
    key=load(D52/'key_plan.json')
    field=load(D52/'field_map.json')
    exact=load(RUN/'numeric_footer_readset.json')
    candidate=load(RUN/'candidate_coverage.json')
    assert receipt['status']=='COMPLETE_KEY_AND_REFERENCE_CANDIDATES_ONLY'
    assert exact['status']=='PARTIAL_EXACT_FOOTER_BUDGET_CAP'
    regroups={p['part_id']:sum(r['rows'] for r in p['row_groups']) for p in key['parts']}
    old=A45.read_bytes()
    assert hashlib.sha256(old).hexdigest()==METADATA_SHA
    older={(e['kind'],e['part_id']):e for e in json.loads(old)['readset']}
    items=[]
    cap=32<<20
    for r in exact['pending_files']:
        pin=r['source_pin']
        n=r['footer_metadata_bytes_remaining']
        items.append(dict(part_id=r['part_id'],kind=r['kind'],pin=pin,
                action='READ_FOOTER_BODY_ONLY_ALREADY_VERIFIED_TRAILER',footer_length=n,
                offset=pin['bytes']-8-n,read_bytes=n,ordinals=r['pending_ordinals']))
    for e in exact['files']:
        if e['group_proof']!='ACCEPTED_A45_ORDINAL_AND_COLUMN_METADATA_BINDING':
            continue
        o=older[e['kind'],e['part_id']]
        assert o['committed_reference']==e['source_pin'] and o['columns']==e['columns']
        # Full footer and trailer are needed only to add column-page byte offsets
        # for these four files. A45 sums and matching row groups are already exact.
        n=o['footer_bytes_required']
        assert type(n) is int and n>8
        items.append(dict(part_id=e['part_id'],kind=e['kind'],pin=e['source_pin'],
                action='READ_FOOTER_WITH_TRAILER_TO_ADD_COLUMN_SPANS',footer_length=n-8,
                offset=e['source_pin']['bytes']-n,read_bytes=n,
                ordinals=sorted(i for g in e['groups'] for i in g['selected_ordinals'])))
    base=exact['footer_actual_read_bytes']
    needed=sum(i['read_bytes'] for i in items)
    assert base+needed<=cap
    stats={}
    for kind in ('facts','quality'):
        partial=exact['summary'][kind]
        pending=[r for r in exact['pending_files'] if r['kind']==kind]
        stats[kind]={'resolved_exact_footprint':partial,
             'candidate_ordinals_pending':sum(r['required_ordinal_count'] for r in pending),
             'full_projected_rows_upper_bound':partial['exact_projected_rows']+sum(regroups[r['part_id']] for r in pending),
             'loose_full_compressed_payload_upper_bound':partial['exact_compressed_bytes']+sum(r['source_pin']['bytes'] for r in pending),
             'upper_bound_meaning':'Unresolved files counted whole. Not an execution budget.'}
        assert stats[kind]['full_projected_rows_upper_bound']<=key['g5_key_rows']
    totals=Counter()
    cross=[]
    for sid,r in candidate['by_native_candidate'].items():
        for name in ('total','ARY','ARQ','only_related_ticker_hits','must_resolve_cross_native_route_hits'):
            totals[name]+=r.get(name,0)
        if r.get('must_resolve_cross_native_route_hits'):
            cross.append(dict(native_id=sid,all_candidate_rows=r['total'],
                snapshot_current_ticker_rows=r.get('current_ticker_hits',0),
                potential_cross_native_rows=r['must_resolve_cross_native_route_hits']))
    result=dict(status='PROPOSED_RESIDUAL_FOOTER_PLAN_ZERO_ADDITIONAL_SOURCE_READ',
        pid=os.getpid(),key_ref_cumulative_source_bytes_locked=receipt['cumulative_source_bytes'],
        financial_numeric_quality_pages_already_read=0,known_ordinal_count=len({
            int(json.loads(line)['parquet_physical_ordinal']) for line in
            (RUN/'candidate_locators.ndjson').read_text().splitlines()}),
        candidate_totals=dict(totals),native_route_conflicts=cross,native_binding_status='ALL_14_PARTIAL_TICKER_CANDIDATES',
        role_footprint=stats,footer_budget=dict(actual_base_bytes=base,missing_exact_budget_bytes=exact['footer_remaining_bytes'],
            additional_complete_offset_bytes=needed,cumulative_proposed_exact_bytes=base+needed,
            prospective_cumulative_cap_proposed=cap,read_items=len(items)),
        role_columns={'facts':field['fact_columns'],'quality':field['quality_columns']},
        remaining_footer_ranges=items, phase_gates=[
            'Obtain only the explicit pending body/trailer ranges; do not reopen key or reference bodies.',
            'Use per-role actual footer ordinal min/max and retain separate physical row-group indexes.',
            'Propose source page cap from exact distinct compressed ranges; keep numeric reads at zero until then.',
            'At numeric stage use periodic streaming of one RG, keep every candidate as evidence, validate native ID/class/entity/date and field quality before interpreting any value.',
            'Use source AR filing date and approved strictly next exchange close only as presumed availability. Keep unclocked and inactive policy uncertainty separate. No MR or replacement values.'])
    assert result['known_ordinal_count']==receipt['keys']['selected']==722
    (HERE/'next_numeric_projection_plan.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:v for k,v in result.items() if k not in ('role_columns','remaining_footer_ranges','phase_gates')},
                     ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
