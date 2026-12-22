"""Select the C125 prespecified native IDs for their declared observation dates."""
from collections import Counter

ANCHOR = 'original_anchor_observation_only'
EXTENDED = 'all_eligible_observation_days'
FORMULAS = ('TALIB::SMA','TALIB::EMA','TALIB::RSI')


def select(plan, anchor, mode=EXTENDED):
    if mode not in {ANCHOR,EXTENDED}:
        raise ValueError('B130_EXACT_SAMPLE_MODE')
    dates={r['observation_session'] for r in plan['adopted_price_days']}
    targets={(b['bucket'],t['native']):t['dates'] for b in plan['expected_bucket_bounds'] for t in b['targets']}
    if len(anchor)!=8 or len({(b,n) for b,n,d in anchor})!=8 or Counter(b for b,n,d in anchor)!={35:4,44:4}:
        raise ValueError('B130_EXACT_PRESPECIFIED_NATIVE_SET')
    result={}
    for bucket,native,day in sorted(anchor):
        key=(bucket,native)
        eligible=targets.get(key,[])
        if len(eligible)!=3 or len(set(eligible))!=3 or not set(eligible)<=dates or day not in eligible:
            raise ValueError('B130_EXACT_THREE_ELIGIBLE_OBSERVATIONS_PER_NATIVE')
        result[key]=tuple(sorted(eligible)) if mode==EXTENDED else (day,)
    return {(b,n,d) for (b,n),days in result.items() for d in days}


def request_keys(cases):
    return [[b,n,d,formula] for b,n,d in sorted(cases) for formula in FORMULAS]
