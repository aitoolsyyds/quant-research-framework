"""Exercise dependency isolation and verify the published audit without reopening the carrier."""
import gzip
import json
from collections import Counter
from pathlib import Path
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from trace import Reader, rd_current, clock, ORD, CLOCK, FIELDS

BASE = Path(__file__).resolve().parent / 'actual_v1'
SID = 'SHARADAR:1'
COHORT = 'HISTORY:200906'


class Fixture:
    def __init__(self, state):
        self.state = state
        self.cuts = {COHORT: clock("2009-07-01T20:00:00+00:00")}
        self.data, self.unknown, self.unscoped = {}, {}, {}

    def supports(self, key, sid):
        return self.state.get('reportperiods',['2008-12-31']), self.state.get('supports_error')

    def row(self, key, sid, rp):
        cells = {f:dict(state='VALID', status='valid_native_fact', value=object(),
                        assumed_available_at='2009-05-01T20:00:00+00:00') for f in FIELDS}
        for f, cell in self.state.items():
            if f in cells:
                cells[f].update(cell)
        return dict(fiscalperiod='2008-FY', reportperiod=rp, cells=cells)


def fixture_checks():
    timing = dict(state='HELD_UNKNOWN', status='HELD_PROVIDER_NO_CLOCK', value=None, **{CLOCK:None})
    assert rd_current(Fixture({'revenueusd': timing}),COHORT,SID)['apparent_usd_only_structure_gate']
    assert not rd_current(Fixture({'revenueusd': timing,'rnd':timing}),COHORT,SID)['apparent_usd_only_structure_gate']
    missing = dict(state='SOURCE_MISSING',status='missing_source',value=None)
    absent = rd_current(Fixture({'rnd':missing}),COHORT,SID)
    assert absent['reference_state']=='PROVED_SOURCE_FIELD_MISSING' and absent['strict_gate'] is None
    assert rd_current(Fixture({'reportperiods':['2007-12-31','2008-12-31']}),COHORT,SID)['strict_gate'] is None
    assert rd_current(Fixture({'reportperiods':['2007-12-31']}),COHORT,SID)['absence_proof'] is None
    assert rd_current(Fixture({'reportperiods':['2008-12-30','2008-12-31']}),COHORT,SID)['strict_gate']=='HELD_AMBIGUOUS_RD_COHORT'
    with tempfile.TemporaryDirectory() as root:
        p=Path(root).resolve()/'a.parquet'
        pq.write_table(pa.table({ORD:[1,2],'forbidden_amount':[123,456]}),p,row_group_size=1)
        r=Reader()
        projected=r.projected(dict(path=str(p),bytes=p.stat().st_size,sha256='TEST'), 'test',(ORD,))
        assert projected==[{ORD:1},{ORD:2}]
        meta=pq.read_metadata(p)
        excluded=[(c.dictionary_page_offset,c.dictionary_page_offset+c.total_compressed_size)
                  for c in (meta.row_group(i).column(1) for i in range(2))]
        assert all(y<=a or b<=x for x,y in r.ledger[0]['compressed_ranges'] for a,b in excluded)


def records(name):
    with gzip.open(BASE/(name+'.jsonl.gz'),'rt',encoding='utf-8') as f:
        return list(map(json.loads,f))


def gaps(rows):
    locs=rows['candidate_locator_evidence']
    if not locs:
        return 'no_shared_candidate'
    if any(r['possibly_visible'] for r in locs):
        return 'some_visible_report_outside_required_window'
    if all(r['model_clock'] is not None for r in locs):
        return 'recorded_candidates_all_after_cutoff'
    return 'no_candidate_visible_in_replay_some_without_modeled_clock'


def readback():
    a=json.loads((BASE/'result.json').read_text())
    ranked=records('rank_members')
    rd=records('rd_members')
    assert len(ranked)==len({(x['rank_node'],x['native']) for x in ranked})==2632
    assert len(rd)==len({(x['cohort'],x['native']) for x in rd})==669
    held=[x for x in ranked if x['state']=='HELD']
    assert len(held)==2630
    rank_gap=Counter(gaps(leaf) for x in held for leaf in (x['current'],x['lag'])
                     if leaf['blocker']=='HELD_UNPROVED_ARY_HISTORY')
    rank_reason=Counter()
    for x in held:
        blockers={leg['blocker'] for leg in (x['current'],x['lag']) if leg['blocker']}
        no_history='HELD_UNPROVED_ARY_HISTORY' in blockers
        notice=any('nonreliance' in b for b in blockers)
        assert no_history or notice
        rank_reason['mixed' if no_history and notice else 'carrier_only' if no_history else 'notice_only']+=1
    assert len(a['rd_held_targets'])==22 and len(a['two_target_carrier_cases'])==2
    rd_gap=Counter(gaps(x) for x in rd if x.get('reason')=='HELD_UNPROVED_ARY_HISTORY')
    rd_notice=[dict(cohort=x['cohort'],native=x['native'],reportperiod=x['reportperiods'][0],
                    leaves=x['leaves']) for x in rd if x['strict_gate']=='HELD_UNKNOWN_RD_QUANTILE_POOL']
    assert len(rd_notice)==4 and all(all(x['leaves'][f]['notice_locators']
                                         for f in ('revenue','rnd')) for x in rd_notice)
    assert not any(x.get('apparent_usd_only_structure_gate') for x in rd)
    l=json.loads((BASE/'read_ledger.json').read_text())
    seen=[r for r in l if r['role']!='control']
    assert len({r['path'] for r in seen})==len(seen)
    assert sum(r['physical_bytes'] for r in l)==a['bytes_read']
    assert all(not {'revenue','rnd','revenueusd'}.intersection(r['columns'])
               for r in l if r['role']=='typed_keys_only')
    roles=Counter()
    for x in l:
        roles[x['role']]+=x['physical_bytes']
    return dict(rank_pair_causes=rank_reason,rank_missing_legs=rank_gap,rd_unknown_history_member_occurrences=rd_gap,
                rd_notice_member_occurrences=rd_notice,rd_usd_only_structure_gate_observed=0,
                physical_bytes_by_role=roles,
                rd_held_target_cohort_own_states=Counter(x['cohort_own_current']['reference_state']
                                                       for x in a['rd_held_targets']))


if __name__=='__main__':
    fixture_checks()
    print(json.dumps(readback(),ensure_ascii=False,indent=2,sort_keys=True))
