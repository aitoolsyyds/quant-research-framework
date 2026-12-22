"""Native monthly membership/data-input batch,not signals or future wealth labels."""
import bisect,calendar,csv,gzip,json,re
from collections import Counter,defaultdict
from datetime import date
from pathlib import Path
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent
V1=ROOT.parent

def rows(name):
    with (V1/'derived'/name).open() as f:return list(csv.DictReader(f))
def code(s):
    try:return str(int(float(s)))
    except (ValueError,TypeError):return ''

def state(values,day,endfield):
    if not values:return None
    i=bisect.bisect_right([r['start_date'] for r in values],day)-1
    if i<0:return None
    r=values[i];end=r[endfield]
    if end and (day>=end if endfield=='end_date_exclusive' else day>end):return None
    return r

def main():
    if (ROOT/'derived/monthly_eligibility_native.parquet').exists():
        raise FileExistsError('Existing membership batch will not be overwritten;use --output-dir for a new reproduction.')
    (ROOT/'derived').mkdir(parents=True,exist_ok=True)
    master=rows('security_master_native.csv');bysymbol={r['ticker']:r for r in master}
    prices=pq.read_table(V1/'derived/prices_boundaries_native.parquet',columns=['permaticker','date'])
    price_keys={(p,d.isoformat()) for p,d in zip(prices['permaticker'].to_pylist(),prices['date'].to_pylist())}
    exchanges=defaultdict(list)
    for r in rows('exchange_intervals_vendor_reconstruction.csv'):exchanges[r['ticker']].append(r)
    sics=defaultdict(list)
    for r in rows('sic_intervals_vendor_reconstruction.csv'):sics[r['ticker']].append(r)
    for groups in [exchanges,sics]:
        for values in groups.values():values.sort(key=lambda r:r['start_date'])
    venue_bad={r['ticker'] for r in json.loads((V1/'derived/exchange_chain_issues.json').read_text())}
    venue_changed={r['ticker'] for r in rows('paired_historical_events.csv') if r['event_family']=='exchange'}
    sic_bad={r['ticker'] for r in json.loads((V1/'derived/sic_chain_issues.json').read_text())}
    life={r['ticker']:r for r in rows('listing_life_boundaries.csv')}
    unit_symbols={s for r in life.values() for s in r['prior_unit_tickers'].split(';') if s}
    unit_perms={int(bysymbol[s]['permaticker']) for s in unit_symbols if s in bysymbol}
    calpath=V1.parent/'纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
    with gzip.open(calpath,'rt') as f:cal=list(csv.DictReader(f))
    month_sessions=defaultdict(list)
    for r in cal:month_sessions[r['session_date'][:7]].append(r)
    months=[];schedule=[]
    for year in range(2010,2026):
        for month in range(1,13):
            m=f'{year}-{month:02d}';end=f'{m}-{calendar.monthrange(year,month)[1]}'
            ny,nm=(year+1,1) if month==12 else (year,month+1)
            first=month_sessions[f'{ny}-{nm:02d}'][0]
            last=month_sessions[m][-1]
            months.append((year*100+month,end,last['session_date']))
            schedule.append(dict(score_month=year*100+month,calendar_month_end=end,last_month_session=last['session_date'],last_month_session_close_utc=last['close'],
               first_following_session=first['session_date'],first_following_session_open_utc=first['open'],score_clock='Membership evaluated at last_month_session_close_utc;signals after close;no same-close execution'))
    with (ROOT/'derived/monthly_schedule_inputs.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(schedule[0]));w.writeheader();w.writerows(schedule)
    score_closes={x["score_month"]:x["last_month_session_close_utc"] for x in schedule}
    counts=Counter();permonth=defaultdict(Counter);buf=[];out=None;universe_rows=0
    for r in master:
        sym=r['ticker'];pid=int(r['permaticker']);lr=life[sym]
        positive=[d for col in ['listed_dates','initiated_dates'] for d in lr[col].split(';') if d]
        exits=[d for d in lr['last_trade_exit_dates'].split(';') if d]
        assert positive and len(exits)<=1
        start=min(positive);end=exits[0] if exits else ''
        sep=[d for d in lr['common_unit_separation_dates'].split(';') if d]
        category=r['category'];base_type=('Preferred' not in category and 'Common Stock' in category)
        for yyyymm,calendar_end,session in months:
            day=session # Membership cutoff is the actual last session close, never calendar end.
            score_at=score_closes[yyyymm]
            vr=state(exchanges[sym],day,'end_date_inclusive');sr=state(sics[sym],day,'end_date_exclusive');sic=code(sr['sic_code']) if sr else ''
            venue=vr['exchange'] if vr else '';reason='ELIGIBLE_VENDOR_RECONSTRUCTION';uncertain=False
            if day<start:reason='BEFORE_SOURCE_LISTED_OR_INITIATED_ANCHOR'
            elif end and day>end:reason='AFTER_SOURCE_LAST_TRADE_EXIT'
            elif sym in venue_bad:reason='UNKNOWN_EXCHANGE_CHAIN_CONFLICT';uncertain=True
            elif not vr:reason='UNKNOWN_LEFT_CENSORED_VENUE';uncertain=True
            elif venue!='NASDAQ':reason='NOT_NASDAQ_AT_MONTH_END'
            elif not base_type:reason='EXCLUDED_NONCOMMON_CATEGORY'
            elif category.startswith('ADR'):reason='UNKNOWN_FOREIGN_CERTIFICATE_TYPE';uncertain=True
            elif pid in unit_perms:reason='EXCLUDED_EXPLICIT_UNIT_SECURITY'
            elif sep and day<min(sep):reason='UNKNOWN_COMMON_BEFORE_EXPLICIT_UNIT_SEPARATION';uncertain=True
            elif sym in sic_bad or not sic:reason='UNKNOWN_HISTORICAL_SIC_REIT_SCREEN';uncertain=True
            elif sic=='6798':reason='EXCLUDED_HISTORICAL_SIC6798_REIT_PROXY'
            elif r['isdelisted']=='Y' and not end and day>r['lastpricedate']:reason='UNKNOWN_UNDATED_EXIT_AFTER_PRICE_COVERAGE';uncertain=True
            eligible=reason=='ELIGIBLE_VENDOR_RECONSTRUCTION';counts[reason]+=1;permonth[yyyymm][reason]+=1
            buf.append(dict(score_month=yyyymm,month_end_date=calendar_end,last_month_session=session,eligibility_asof_session=session,eligibility_asof_utc=score_at,
                event_time_precision='DATE_ONLY_VENDOR_EFFECTIVE_OR_ESTIMATE;SAME_SESSION_APPLIED_BY_DECLARED_DATE_POLICY',
                last_trade_session_inclusive=True,label_availability_filters_membership=False,security_id=f'SHARADAR:{pid}',permaticker=pid,
                ticker_canonical=sym,exchange_reconstructed=venue,sic_reconstructed=sic,category_snapshot=category,
                eligible=eligible,eligibility_unknown=uncertain,eligibility_reason=reason,
                has_exact_month_end_price=(pid,session) in price_keys,
                life_start_date=start,life_start_evidence=lr['start_evidence'],last_trade_exit_date=end,
                venue_date_precision='VENDOR_EFFECTIVE_OR_REVIEWED_ESTIMATE',
                membership_policy='SOURCE_EVENT_HISTORY_COMPLETE_WITHIN_COVERAGE_SCORE_SESSION_v2',
                type_policy='INTRINSIC_VENDOR_COMMON_CATEGORY_PLUS_EXPLICIT_UNIT_EVENTS_AND_HISTORICAL_SIC6798_PROXY_v1',
                unconditional_current_exchange_backfill=False,venue_has_paired_history_events=sym in venue_changed,
                venue_evidence_basis='PAIRED_EXCHANGE_EVENTS_PLUS_LIFE' if sym in venue_changed else 'LAST_LISTED_METADATA_PLUS_NO_OMITTED_EVENTS_ASSUMPTION'))
            if len(buf)>=32768:
                t=pa.Table.from_pylist(buf)
                if out is None:out=pq.ParquetWriter(ROOT/'derived/monthly_eligibility_native.parquet',t.schema,compression='zstd')
                out.write_table(t);universe_rows+=len(buf);buf=[]
    if buf:
        out.write_table(pa.Table.from_pylist(buf));universe_rows+=len(buf)
    out.close()
    with (ROOT/'derived/monthly_eligibility_coverage.csv').open('w',newline='') as f:
        names=['score_month','source_security_denominator','eligible','unknown']+sorted(counts)
        w=csv.DictWriter(f,fieldnames=names);w.writeheader()
        for m,_,_ in months:
            c=permonth[m];w.writerow(dict(score_month=m,source_security_denominator=len(master),eligible=c['ELIGIBLE_VENDOR_RECONSTRUCTION'],unknown=sum(v for k,v in c.items() if k.startswith('UNKNOWN_')),**{k:c[k] for k in sorted(counts)}))
    result=dict(universe_rows=universe_rows,source_securities=len(master),score_months=192,status_counts=dict(counts),
        eligible_month_min=min(permonth[m]['ELIGIBLE_VENDOR_RECONSTRUCTION'] for m,_,_ in months),
        eligible_month_max=max(permonth[m]['ELIGIBLE_VENDOR_RECONSTRUCTION'] for m,_,_ in months),
        source_date_estimation_uncertainty='Not exact per-row timing;transition boundary dates need case review anddeclared sensitivity',
        explicit_unit_security_ids=len(unit_perms),
        eligibility_clock="Last exchange session close of score month;last trade session inclusive;date-only events applied on effective date",
        important='These are input-quality andvendor-reconstructed membership counts,not factor scores,pairs,labels orvalidity results.')
    (ROOT/'derived/purpose_batch_summary.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(result,ensure_ascii=False,indent=2))

if __name__=='__main__':
    import argparse
    parser=argparse.ArgumentParser();parser.add_argument('--output-dir',type=Path)
    args=parser.parse_args()
    if args.output_dir:
        candidate=args.output_dir.resolve()
        if not candidate.is_relative_to(V1):raise ValueError('Output must remain within the authorized review directory')
        ROOT=candidate
    main()
