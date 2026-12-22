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

def rows(name):
    with (ROOT/'derived'/name).open() as f:return list(csv.DictReader(f))
def code(s):
    try:return str(int(float(s)))
    except (ValueError,TypeError):return ''

def main():
    from build_source_map import table
    master=rows('security_master_native.csv');byperm={int(r['permaticker']):r for r in master};bysymbol={r['ticker']:r for r in master}
    fundamental_meta={int(r['permaticker']):r for r in table('tickers') if r['table']=='fundamentals'}
    aliases=rows('cross_table_verified_price_aliases.csv');aliasid={r['raw_alias']:int(r['permaticker']) for r in aliases}
    # Normalize only the small derived boundary subset,not source ZIPs. Preserve
    # raw ticker separately;do not concatenate different class price series.
    src=ROOT/'derived/prices_month_boundaries.parquet';dest=ROOT/'derived/prices_boundaries_native.parquet'
    writer=None;alias_counts=Counter();price_keys=set()
    for b in pq.ParquetFile(src).iter_batches(batch_size=65536):
        t=pa.Table.from_batches([b]);ids=t['permaticker'].to_pylist();symbols=t['ticker'].to_pylist()
        canonical=[]
        for i,(pid,sym) in enumerate(zip(ids,symbols)):
            if pid is None and sym in aliasid:ids[i]=pid=aliasid[sym];alias_counts[sym]+=1
            canonical.append(byperm[pid]['ticker'] if pid in byperm else None)
        t=t.set_column(t.schema.get_field_index('permaticker'),'permaticker',pa.array(ids,type=pa.int64()))
        t=t.append_column('canonical_ticker',pa.array(canonical,type=pa.string()))
        if writer is None:writer=pq.ParquetWriter(dest,t.schema,compression='zstd')
        writer.write_table(t)
        for pid,d in zip(ids,t['date'].to_pylist()):
            if pid is not None:price_keys.add((pid,d.isoformat()))
    writer.close()
    # Reuse the verified legacy-ID mapping for annual inputs too. Price units
    # never supply company reporting currency;that comes from fundamentals meta.
    aryout=None;ary_alias_counts=Counter()
    for b in pq.ParquetFile(ROOT/'derived/ARY_native_inputs.parquet').iter_batches(batch_size=65536):
        t=pa.Table.from_batches([b]);ids=t['permaticker'].to_pylist();syms=t['ticker'].to_pylist();cur=t['currency_metadata_at_snapshot'].to_pylist();canon=[]
        for i,(pid,sym) in enumerate(zip(ids,syms)):
            if pid is None and sym in aliasid:
                ids[i]=pid=aliasid[sym];ary_alias_counts[sym]+=1
                cur[i]=fundamental_meta.get(pid,{}).get('currency')
            canon.append(byperm.get(pid,{}).get('ticker'))
        t=t.set_column(t.schema.get_field_index('permaticker'),'permaticker',pa.array(ids,type=pa.int64()))
        t=t.set_column(t.schema.get_field_index('currency_metadata_at_snapshot'),'currency_metadata_at_snapshot',pa.array(cur,type=pa.string()))
        t=t.append_column('canonical_ticker',pa.array(canon,type=pa.string()))
        if aryout is None:aryout=pq.ParquetWriter(ROOT/'derived/ARY_inputs_native.parquet',t.schema,compression='zstd')
        aryout.write_table(t)
    aryout.close()
    exchanges=defaultdict(list)
    for r in rows('exchange_intervals_vendor_reconstruction.csv'):exchanges[r['ticker']].append(r)
    sics=defaultdict(list)
    for r in rows('sic_intervals_vendor_reconstruction.csv'):sics[r['ticker']].append(r)
    for groups in [exchanges,sics]:
        for values in groups.values():values.sort(key=lambda r:r['start_date'])
    venue_bad={r['ticker'] for r in json.loads((ROOT/'derived/exchange_chain_issues.json').read_text())}
    venue_changed={r['ticker'] for r in rows('paired_historical_events.csv') if r['event_family']=='exchange'}
    sic_bad={r['ticker'] for r in json.loads((ROOT/'derived/sic_chain_issues.json').read_text())}
    life={r['ticker']:r for r in rows('listing_life_boundaries.csv')}
    unit_symbols={s for r in life.values() for s in r['prior_unit_tickers'].split(';') if s}
    unit_perms={int(bysymbol[s]['permaticker']) for s in unit_symbols if s in bysymbol}
    calpath=ROOT.parent/'纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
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
               first_following_session=first['session_date'],first_following_session_open_utc=first['open'],score_clock='Bind exact after-New-York-month-end timestamp in framework;no same-close execution'))
    with (ROOT/'derived/monthly_schedule_inputs.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(schedule[0]));w.writeheader();w.writerows(schedule)
    def state(values,day,endfield):
        if not values:return None
        i=bisect.bisect_right([r['start_date'] for r in values],day)-1
        if i<0:return None
        r=values[i];end=r[endfield]
        if end and (day>=end if endfield=='end_date_exclusive' else day>end):return None
        return r
    counts=Counter();permonth=defaultdict(Counter);buf=[];out=None;universe_rows=0
    for r in master:
        sym=r['ticker'];pid=int(r['permaticker']);lr=life[sym]
        positive=[d for col in ['listed_dates','initiated_dates'] for d in lr[col].split(';') if d]
        exits=[d for d in lr['last_trade_exit_dates'].split(';') if d]
        assert positive and len(exits)<=1
        start=min(positive);end=exits[0] if exits else ''
        sep=[d for d in lr['common_unit_separation_dates'].split(';') if d]
        category=r['category'];base_type=('Preferred' not in category and 'Common Stock' in category)
        for yyyymm,day,session in months:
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
            buf.append(dict(score_month=yyyymm,month_end_date=day,last_month_session=session,security_id=f'SHARADAR:{pid}',permaticker=pid,
                ticker_canonical=sym,exchange_reconstructed=venue,sic_reconstructed=sic,category_snapshot=category,
                eligible=eligible,eligibility_unknown=uncertain,eligibility_reason=reason,
                has_exact_month_end_price=(pid,session) in price_keys,
                life_start_date=start,life_start_evidence=lr['start_evidence'],last_trade_exit_date=end,
                venue_date_precision='VENDOR_EFFECTIVE_OR_REVIEWED_ESTIMATE',
                membership_policy='SOURCE_EVENT_HISTORY_COMPLETE_WITHIN_COVERAGE_ASSUMPTION_v1',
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
    # Relation edge is a company-factor bridge from its recorded date only,never
    # a price join. Keep ambiguous/missing/current-CIK-only relationships explicit.
    bridges=[]
    for r in rows('issuer_relation_edges.csv'):
        primary=bysymbol.get(r['ticker']);secondary=bysymbol.get(r['contraticker'])
        if not primary or not secondary:continue
        same=primary['current_company_cik_candidate'] and primary['current_company_cik_candidate']==secondary['current_company_cik_candidate']
        has_fund=int(primary['permaticker']) in fundamental_meta
        bridges.append(dict(source_ticker=r['ticker'],source_permaticker=primary['permaticker'],receiving_ticker=r['contraticker'],receiving_permaticker=secondary['permaticker'],
              relation_source_date=r['date'],current_CIK_match=bool(same),source_has_fundamental_metadata=has_fund,
              bridge_status='VENDOR_DATED_RELATION_SAME_CURRENT_CIK_FACTOR_ONLY' if same and has_fund else 'WAIT_ISSUER_LINEAGE_OR_FUNDAMENTAL_SOURCE_REVIEW',
              use_rule='Company total-assets factor only;not per-share fields.No earlier-than-relation mapping;not a complete lifetime issuer bridge;never concatenate class prices'))
    with (ROOT/'derived/issuer_factor_bridges.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(bridges[0]));w.writeheader();w.writerows(bridges)
    result=dict(universe_rows=universe_rows,source_securities=len(master),score_months=192,status_counts=dict(counts),
        eligible_month_min=min(permonth[m]['ELIGIBLE_VENDOR_RECONSTRUCTION'] for m,_,_ in months),
        eligible_month_max=max(permonth[m]['ELIGIBLE_VENDOR_RECONSTRUCTION'] for m,_,_ in months),
        source_date_estimation_uncertainty='Not exact per-row timing;transition boundary dates need case review anddeclared sensitivity',
        price_alias_rows_fixed_in_boundary_subset=dict(alias_counts),ARY_alias_rows_fixed=dict(ary_alias_counts),explicit_unit_security_ids=len(unit_perms),factor_relation_edges=len(bridges),
        important='These are input-quality andvendor-reconstructed membership counts,not factor scores,pairs,labels orvalidity results.')
    (ROOT/'derived/purpose_batch_summary.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(result,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
