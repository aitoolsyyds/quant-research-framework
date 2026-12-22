"""Check proof boundaries and the exact plan using only plan outputs."""
import hashlib
import json

from plan import HERE, absence_status, witness_window, COLUMNS, ORD


def main():
    base=dict(coverage_matches=True,possible_current_or_window_rows=0,blocked_relevant_candidate=False,
              before_or_unknown=False)
    classify=lambda **changes:absence_status(**(base|changes))
    assert classify().startswith('PROVED_NO_ADOPTED_ARY')
    assert classify(coverage_matches=False)=='UNPROVED'
    assert classify(blocked_relevant_candidate=True)=='UNPROVED'
    assert classify(possible_current_or_window_rows=1,before_or_unknown=True)=='CANDIDATE_PRESENT_REQUIRES_SELECTION'
    assert classify(possible_current_or_window_rows=1).startswith('PROVED_NO_ADOPTED_ARY')
    assert classify(decision_uses_individual_regression=True)=='WINDOW_PROOF_DOES_NOT_CERTIFY_REGRESSION_AXIS'
    assert witness_window('HISTORY:201001','carrier')==['2008-08','2009-07']
    assert witness_window('HISTORY:200906','cohort')==['2008-12','2008-12']
    assert witness_window('HISTORY:200401','carrier')==['2002-08','2003-07']
    a=json.loads((HERE/'result.json').read_bytes())
    raw=(HERE/'optional_g5_key_projection.json').read_bytes()
    assert hashlib.sha256(raw).hexdigest()==a['optional_projection_sha']
    p=json.loads(raw)
    assert len({f['source']['path'] for f in p['files']})==len(p['files'])==531
    assert set(a['source_census'])=={'PRESERVED_ARY_INPUT','UNRELATED_DIMENSION','KNOWN_FUTURE_FILING'}
    assert sum(a['source_census'].values())==a['source_snapshot']['physical_rows']==3240442
    assert len(a['historical_nodes'])==18 and a['published_absence_certificates']==0
    assert all(ORD in cols and not {'revenue','revenueusd','rnd'}.intersection(cols) for cols in COLUMNS.values())
    assert sum(n for f in p['files'] for g in f['groups'] for _,n,_ in g['spans'])==p['encoded_page_total']
    print('Coverage proof fixtures, scope, frozen projection digest and exact page bytes passed')


if __name__=='__main__':
    main()
