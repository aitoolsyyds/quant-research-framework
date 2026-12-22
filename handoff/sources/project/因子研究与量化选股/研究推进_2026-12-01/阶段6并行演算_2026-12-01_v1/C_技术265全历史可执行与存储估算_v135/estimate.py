"""Read frozen scope and output metadata. No price, result body or formulas."""
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
import json
import shutil

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
pins={}


def obj(path):
    b=path.read_bytes()
    pins[path.name]=dict(path=str(path),bytes=len(b),sha256=sha256(b).hexdigest())
    return json.loads(b)


def approximate(n):
    return int(n+Fraction(1,2))


def scenario(pool, days, components):
    es=pool*days
    k=es*components
    return dict(eligible_pairs_rounded=approximate(es),keys_rounded=approximate(k),
                float_or_int64_bytes_rounded=approximate(k*8),value_status_clock_bytes_rounded=approximate(k*13),
                max_253_session_year_13B_rounded=approximate(pool*253*components*13))


def main():
    scope=obj(CTL/'正式样本计算范围_v1.json')
    clocks=obj(CTL/'B123_C122日度模型时钟与八日资格范围中控采用_v1.json')
    pilot=obj(NUM/'C_技术265八日资格实际执行交付_v124/qualification_readback.json')
    sparse=obj(NUM/'C_技术265两桶断点恢复真实交付_v134/bucket_35_handoff.json')
    cost=obj(NUM/'C_递归77桶00实际演算_v97/readback.json')
    rt=obj(NUM/'C_递归77桶00实际演算_v97/execution_receipt.json')
    catalog=obj(NUM/'C_技术265六日两桶校准入口准备_v125/readset.json')
    kinds={}
    for s in catalog['sources']:
        kind=s.get('raw_kind',s.get('scalar_kinds'))
        for c in s['components']:
            value=kind[c] if isinstance(kind,dict) else kind
            kinds[value]=kinds.get(value,0)+1
    assert len(catalog['sources'])==265 and sum(kinds.values())==316 and scope['native_definitions']==527
    day=clocks['independent_calendar_rows']
    candidate=clocks['candidate_positions']//len(pilot['dates'])
    assert day==4024 and candidate==21052 and sum(pilot['states'].values())==clocks['candidate_positions']
    mean=Fraction(pilot['states']['ELIGIBLE'],len(pilot['dates']))
    low=scenario(Fraction(489677,192),day,316)
    mid=scenario(mean,day,316)
    sparse_bpk=Fraction(sparse['result_encoded_bytes'],sparse['keys'])
    before=shutil.disk_usage(HERE).free
    fixed_seconds=rt['costs']['elapsed']
    assert fixed_seconds > 0
    c133_out=Path(sparse['commit']['path'])
    c133_log=NUM/'C_技术265两桶断点恢复真实交付_v134/native.log'
    recovery_interval=c133_out.stat().st_birthtime-c133_log.stat().st_birthtime
    out=dict(scope='2010-2025 price calculation envelope, awaiting daily roster and releases',sources=265,components=316,
             type_components=kinds,finite_components=209,recursive_components=107,sessions=day,
             actual_eligibility_total_and_exact_keys=None,count_formula='316 × sum of daily ELIGIBLE; finite 209 × E; recursive 107 × E',
             full_qualification_positions=day*candidate,theoretical_price_key_max_if_all_candidates_eligible=day*candidate*316,
             qualification_probe=dict(dates=len(pilot['dates']),states=pilot['states'],eligible_mean=approximate(mean)),
             monthly_average_proxy=low,eight_date_eligible_proxy=mid,
             crossed_reference=dict(single_20201231_window_bound_bytes=3399499186,if_repeated_for_4024_sessions_bytes=3399499186*day,
                explanation='Repeated identical physical scope hypothetical, not selected readset'),
             current_c133_bucket35=dict(keys=sparse['keys'],states=sparse['states'],
                       output_gzip_bytes=sparse['result_encoded_bytes'],ratio_bytes_per_key=float(sparse_bpk),
                       observed_local_commit_seconds_after_log_creation=recovery_interval,reused_keys=77736,
                       newly_computed_keys=13272,
                       if_same_bytes_per_key_full_proxy=approximate(mid['keys_rounded']*sparse_bpk)),
             c97=dict(keys=cost['keys'],gzip_bytes=cost['output_gzip_bytes'],canonical_bytes=cost['output_canonical_bytes'],
                      observed_run_seconds=fixed_seconds,
                      hypothetical_full_endpoint_replay_seconds=mid['eligible_pairs_rounded']*107*fixed_seconds/cost['keys'],comment='Existing terminal evidence; not an optimized full-span rate'),
             observed_free_bytes=before,free_above_8GiB_reserve=before-(8<<30),
             evidence=pins,actual_new_data_body_reads=0,actual_calculations=0,effects=False)
    dest=HERE/'capacity_estimates.json'
    with dest.open('x') as h:
        json.dump(out,h,ensure_ascii=False,indent=2,sort_keys=True)
        h.write('\n')
    print({k:v for k,v in out.items() if k!='evidence'})


if __name__=='__main__':
    main()
