"""Compare snapshot price modes without joining unproved security lifetimes."""
from collections import defaultdict,Counter
import csv
import json
from acquire import ROOT,now


def run():
    manifest=[json.loads(x) for x in (ROOT/'price_manifest.jsonl').read_text().splitlines()]
    groups=defaultdict(dict)
    for r in manifest:
        if r['status']=='downloaded': groups[r['symbol']][r['adjustment_mode']]=r
    checks=[];counts=Counter()
    for symbol,modes in groups.items():
        rec=dict(symbol=symbol,as_of_utc=now(),security_id=None,
                 historical_eligibility_status='NOT_VERIFIED',adjustment_events_status='NOT_VERIFIED')
        reasons=[]
        if set(modes)!=set(['raw','full','split']):
            reasons.append('incomplete_adjustment_modes')
        elif any(r['ohlcv_invalid_rows'] or r['duplicate_dates'] or not r['monotonic'] for r in modes.values()):
            reasons.append('invalid_or_nonunique_ohlcv')
        else:
            data={}
            for mode,r in modes.items():
                with open(r['path']) as f:
                    data[mode]={row[0]:list(map(float,row[1:])) for row in csv.reader(f)}
            sets={mode:set(d) for mode,d in data.items()}
            rec['date_counts']={m:len(s) for m,s in sets.items()}
            if not sets['raw']==sets['full']==sets['split']:
                reasons.append('different_date_sets_no_intersection_upgrade')
            bad=0;tested=0
            for date in sets['raw']&sets['full']&sets['split']:
                raw=data['raw'][date]
                for mode in ['full','split']:
                    adjusted=data[mode][date];factor=adjusted[3]/raw[3]
                    tested+=1
                    bad+=any(abs(adjusted[i]-raw[i]*factor)>max(.005,abs(adjusted[i])*.0001) for i in range(3))
            rec.update(common_date_mode_checks=tested,ohlc_scalar_factor_mismatch_rows=bad)
            if bad: reasons.append('ohlc_adjustment_not_single_close_ratio')
        rec['isolation_reasons']=reasons
        rec['engineering_status']='QUARANTINE' if reasons else 'FORMAT_AND_SCALAR_CHECK_PASS_IDENTITY_AND_EVENTS_WAIT'
        # Even the passing category needs original identity/action evidence.
        rec['research_status']='WAIT_IDENTITY_ELIGIBILITY_ACTIONS'
        counts[rec['engineering_status']]+=1
        for reason in reasons: counts[reason]+=1
        checks.append(rec)
    result=dict(as_of_utc=now(),counts=dict(counts),checks=checks,
                scalar_tolerance='max(0.005 price units, abs(adjusted_price)*0.0001)',
                note='No clipping dates, no factor fill1, no cash dividend inference; apparent consistency is not independent correctness.')
    (ROOT/'derived/cross_mode_quality.json').write_text(json.dumps(result,indent=2))
    print(result['counts'],flush=True)


if __name__=='__main__':run()
