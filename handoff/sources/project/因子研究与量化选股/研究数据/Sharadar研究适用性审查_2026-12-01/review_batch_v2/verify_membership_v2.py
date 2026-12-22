"""Streaming v1/v2 date-cutoff regression and immutable source-binding check."""
import csv,hashlib,json
from collections import Counter,defaultdict
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent
V1=ROOT.parent

def sha(p):
    h=hashlib.sha256()
    with p.open('rb') as f:
        for b in iter(lambda:f.read(1024*1024),b''):h.update(b)
    return h.hexdigest()

def main():
    manifest=json.loads((V1/'review_batch_v1_manifest.json').read_text())
    for x in manifest['artifacts']:
        p=Path(x['path']);assert p.stat().st_size==x['bytes'] and sha(p)==x['sha256'],p
    events=defaultdict(list)
    with (V1/'derived/paired_historical_events.csv').open() as f:
        for x in csv.DictReader(f):events[x['ticker']].append(x)
    cols=['score_month','month_end_date','last_month_session','permaticker','ticker_canonical','eligible','eligibility_reason','exchange_reconstructed','sic_reconstructed','last_trade_exit_date','has_exact_month_end_price']
    old=pq.ParquetFile(V1/'derived/monthly_eligibility_native.parquet')
    new=pq.ParquetFile(ROOT/'derived/monthly_eligibility_native.parquet')
    changes=[];exit_boundary=[];guards=[];transition=Counter();n=eligible=equal_exit=eligible_no_quote=0;clock_counts=Counter();venue_basis=Counter()
    for a,b in zip(old.iter_batches(batch_size=32768,columns=cols),new.iter_batches(batch_size=32768)):
        aa=a.to_pylist();bb=b.to_pylist();assert len(aa)==len(bb)
        for x,y in zip(aa,bb):
            n+=1;assert (x['permaticker'],x['score_month'])==(y['permaticker'],y['score_month'])
            session=y['last_month_session'];end=y['month_end_date'];assert y['eligibility_asof_session']==session
            assert y['eligibility_asof_utc'] and y['label_availability_filters_membership'] is False
            clock_counts[y['score_month']]+=1
            if y['eligible']:
                eligible+=1;venue_basis[y['venue_evidence_basis']]+=1
                assert y['life_start_date']<=session
                assert not y['last_trade_exit_date'] or session<=y['last_trade_exit_date']
                assert y['exchange_reconstructed']=='NASDAQ'
                eligible_no_quote+=not y['has_exact_month_end_price']
            changed=any(x[c]!=y[c] for c in ['eligibility_reason','exchange_reconstructed','sic_reconstructed'])
            detail={k:y[k] for k in cols};detail.update(old_reason=x['eligibility_reason'],old_venue=x['exchange_reconstructed'],old_sic=x['sic_reconstructed'],eligibility_asof_utc=y['eligibility_asof_utc'])
            if changed:
                changes.append(detail);transition[(x['eligibility_reason'],y['eligibility_reason'])]+=1
            exit=y['last_trade_exit_date']
            if exit and session<=exit<end:
                exit_boundary.append(detail)
                assert y['eligibility_reason']!='AFTER_SOURCE_LAST_TRADE_EXIT'
                equal_exit+=exit==session
            for ev in events[y['ticker_canonical']]:
                if session<ev['date']<=end and ev['event_family'] in ['exchange','sicchange']:
                    field='exchange_reconstructed' if ev['event_family']=='exchange' else 'sic_reconstructed'
                    expected=ev['from_value']
                    if field=='sic_reconstructed':expected=str(int(float(expected)))
                    assert y[field]==expected,(y,ev)
                    guards.append(dict(**detail,event_family=ev['event_family'],event_date=ev['date'],pre_event_value=expected,post_event_value=ev['to_value']))
    assert n==old.metadata.num_rows==new.metadata.num_rows==4041984
    assert len(clock_counts)==192 and set(clock_counts.values())=={21052}
    assert len(exit_boundary)==238
    for name,rs in [('v1_v2_state_changes.csv',changes),('last_trade_calendar_gap_238.csv',exit_boundary),('post_score_transition_guards.csv',guards)]:
        if rs and not (ROOT/'derived'/name).exists():
            with (ROOT/'derived'/name).open('w',newline='') as f:
                w=csv.DictWriter(f,fieldnames=list(rs[0]));w.writeheader();w.writerows(rs)
    from build_membership_v2 import state
    # No actual venue/SIC transitions occur in the 192 month-end weekend gaps.
    # Exercise the same production selector on a deliberate date-gap boundary.
    venue=[dict(start_date='2021-01-01',end_date_inclusive='2021-02-27',exchange='NASDAQ'),dict(start_date='2021-02-28',end_date_inclusive='',exchange='NYSE')]
    assert state(venue,'2021-02-26','end_date_inclusive')['exchange']=='NASDAQ'
    assert state(venue,'2021-02-28','end_date_inclusive')['exchange']=='NYSE'
    sic=[dict(start_date='2021-01-01',end_date_exclusive='2021-02-28',sic_code='3571'),dict(start_date='2021-02-28',end_date_exclusive='',sic_code='6798')]
    assert state(sic,'2021-02-26','end_date_exclusive')['sic_code']=='3571'
    assert state(sic,'2021-02-28','end_date_exclusive')['sic_code']=='6798'
    result=dict(synthetic_weekend_transition_guards='PASS;production state selector;not empirical source cases',
status='PASS_PROGRAM_AND_BOUNDARY_REGRESSION_ONLY',v1_frozen_files_verified=len(manifest['artifacts']),rows=n,eligible=eligible,eligible_without_exact_quote=eligible_no_quote,eligible_venue_basis=dict(venue_basis),state_changed_rows=len(changes),last_trade_gap_cases=len(exit_boundary),last_trade_on_score_session_cases=equal_exit,post_score_transition_cases=len(guards),reason_transitions=[dict(old=k[0],new=k[1],rows=v) for k,v in transition.items()],v1_manifest_sha256=sha(V1/'review_batch_v1_manifest.json'),limits='No uplift of vendor history completeness,category or date-only event precision;not labels or factor validity.')
    receipt=ROOT/'derived/verification.json'
    if receipt.exists():assert json.loads(receipt.read_text())==result,'Frozen verification result differs'
    else:receipt.write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(result,ensure_ascii=False,indent=2))
if __name__=='__main__':main()
