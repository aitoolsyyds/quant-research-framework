"""Overlay source evidence onto every previously requested code without upgrading scope."""
import csv,json
from pathlib import Path
ROOT=Path(__file__).resolve().parent

def main():
    f2=ROOT.parent/'历史纳斯达克资格与价格分段_2026-11-30'
    claims=json.loads((ROOT/'derived/issuer_reported_intervals.json').read_text())
    with (f2/'derived/all_4315_identity_price_coverage.csv').open() as f:old=list(csv.DictReader(f))
    rows=[]
    for r in old:
        cs=[x for x in claims if x['vendor_request_code']==r['ticker_request']]
        rows.append(dict(ticker_request=r['ticker_request'],request_scope=r['request_scope'],f2_case_segments=r['case_segments'],
          affirmative_interval_claims=len(cs),claim_ids=';'.join(x['claim_id'] for x in cs),
          f3_observation_only=r['ticker_request']=='AMZN',
          actual_public_tickers=';'.join(sorted({x['actual_public_ticker'] for x in cs})),
          eligibility_evidence_status='ISSUER_REPORTED_INTERVAL_ADMISSIBILITY_PENDING' if cs else r['historical_eligibility'],
          complete_historical_qualification=False,formal_study_scope_approved=False))
    with (ROOT/'derived/all_4315_coverage_overlay.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    assert len(rows)==4315 and sum(r['affirmative_interval_claims'] for r in rows)==8

if __name__=='__main__':main()
