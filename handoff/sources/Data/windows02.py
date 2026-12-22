"""Reconcile price conventions, all expected sessions, exit and capital action flags, without forward prices."""
from source02 import *
from collections import Counter, defaultdict
def bars(db,src,tables,v,lane,times,sessions,records,inside,hist):
    required=times['input_sessions']
    start,finish=required[0],required[-1]
    cutoff=times['cutoff'][:10]
    days=[d for d in sessions if start<=d<=finish]
    years=sorted({int(d[:4]) for d in days})
    require(len(days)>=len(required) and finish<=times['observation']<=cutoff and cutoff<'2021-01-01','calendar limit')
    files=[getfile(src,tables,'stocks',year,v) for year in years]
    db.execute('create or replace temp table window_dates as select unnest(?) as day',[days])
    db.execute('create or replace temp table needed_dates as select unnest(?) as day',[required])
    cols=['open','high','low','close','volume','closeadj','closeunadj']
    typed=', '.join('try_cast("'+k+'" as double) as v'+str(i) for i,k in enumerate(cols))
    table(db,'bars',files,'ticker,date as day,lastupdated,'+typed,
         'where date between ? and ? and ticker in (select ticker from required where not outlier)',[start,finish])
    db.execute("""create or replace temp table win as
      with grouped as (
        select ticker,day,count(*) as copies,min(lastupdated) revised,
        min(v0) o,min(v1) h,min(v2) l,min(v3) c,min(v4) vol,min(v5) adj,min(v6) unadj
        from bars group by ticker,day)
      select r.sid,t.day,n.day is not null wanted,
        coalesce(a.copies,0) copies,revised,o,h,l,c,vol,adj,unadj,
        coalesce(copies=1 and isfinite(o) and isfinite(h) and isfinite(l) and isfinite(c) and
           l>0 and l<=least(o,c) and greatest(o,c)<=h and isfinite(vol) and vol>0,false) oh_valid,
        coalesce(copies=1 and isfinite(c) and c>0,false) close_valid,
        coalesce(copies=1 and isfinite(adj) and adj>0,false) adj_valid
      from required r cross join window_dates t left join grouped a on r.ticker=a.ticker and t.day=a.day
         left join needed_dates n on n.day=t.day where not r.outlier""")
    require(db.execute("select count(*) from win").fetchone()[0]==len(days)*len(inside),'expected bar cross product')
    allstats=strict(db.execute("""select sid,count(*),countif(copies=0),countif(copies>1),countif(oh_valid),
        countif(wanted),countif(wanted and copies=0),countif(wanted and copies>1),countif(wanted and oh_valid),
        countif(wanted and close_valid),countif(wanted and adj_valid),countif(wanted and vol=0),
        countif(wanted and copies=1 and vol is null),countif(wanted and revised>?),
        countif(wanted and copies>0 and try_cast(revised as date) is null),
        countif(wanted and unadj>0 and isfinite(unadj))
        from win group by sid""",[cutoff]).fetchall(),inside)
    lookup=defaultdict(dict)
    for sid,day,n,c,adjusted,flags in db.execute('select sid,day,copies,c,adj,oh_valid from win where wanted order by sid,day').fetchall():
        px=adjusted if lane=='long' else c
        lookup[sid][day]=px if n==1 and px and px>0 and math.isfinite(px) else None
    outside=dict(db.execute('''select r.sid,count(*) from bars b join required r using(ticker)
             anti join window_dates t on b.day=t.day group by r.sid''').fetchall())
    missing_dates=defaultdict(list)
    for sid,day,n,vol,ok in db.execute('select sid,day,copies,vol,oh_valid from win where wanted and not oh_valid order by sid,day').fetchall():
        why='missing_bar' if n==0 else 'multiple_bars' if n>1 else 'missing_volume' if vol is None else 'zero_volume' if vol==0 else 'other_invalid_ohlcv'
        missing_dates[sid].append([day,why])
    totals=Counter()
    for sid in inside:
        row=records[sha(sid.encode())]
        (total,missing,duplicates,valid,want,gap,dup,ok,close,closeadj,zeros,no_volume,
             late,no_revision,raw_count)=allstats[sid]
        require(total==len(days) and want==len(required) and list(lookup[sid])==required,'truncated input dates')
        comparable=Counter()
        failed=[]
        factors=hist[sid]
        for d,val in factors.items():
            px=lookup[sid][d]
            if val is None or px is None:
                flag='both_missing' if px is None and val is None else ('partition_gap' if px is None else 'frozen_gap')
            elif val==px:flag='exact'
            elif math.isclose(val,px,rel_tol=1e-12,abs_tol=1e-12):flag='rounding_only'
            else:flag='different'
            comparable[flag]+=1
            if flag!='exact':failed.append([d,flag])
        complete=want==(closeadj if lane=='long' else close)
        exact=comparable['exact']==len(factors)
        row['prices']=dict(window_expected=want,missing_bars=gap,duplicate_bars=dup,
             valid_adjusted_ohlcv=ok,positive_close=close,positive_closeadj=closeadj,positive_closeunadj=raw_count,
             zero_volume=zeros,missing_volume=no_volume,later_update=late,missing_update_date=no_revision,
             rule_price_complete=complete,formula_fields_match=exact,reconciled=dict(comparable),differences=failed,
             extra_non_session_rows=outside.get(sid,0),invalid_sessions=missing_dates[sid],
             input_price_screen_only=row['input_screen'],strict_window_diagnostic=bool(ok==want and complete and exact),
             current_or_historical_signal_authorized=False,
             all_sessions=dict(expected=total,missing_bars=missing,duplicate_bars=duplicates,valid_ohlcv=valid))
        for k,b in [('complete_formula_window',complete),('exact_rule_fields',exact),('all_required_ohlcv',ok==want),
               ('full_daily_ohlcv',valid==total),('positive_volume_missing',bool(zeros or no_volume)),
               ('revised_after_lock',late>0),('price_difference',comparable['different']>0),
               ('price_difference_in_old_screen',comparable['different']>0 and row['input_screen']),
               ('complete_exact_old_screen',complete and exact and row['input_screen']),
               ('has_gap',gap>0),('duplicate',dup>0),('extra_non_session',outside.get(sid,0)>0)]:
            totals[k]+=int(b)
        require(len(missing_dates[sid])==want-ok,'missing states')
        totals['old_screen_zero_volume_keys']+=int(bool(zeros) and row['input_screen'])
        totals['old_screen_zero_volume_bars']+=zeros*int(row['input_screen'])
        totals['original_common_zero_volume_keys']+=int(bool(zeros) and row['old_common_pool'])
        totals['old_screen_incomplete_ohlcv']+=int(ok!=want and row['input_screen'])
        totals['required_bars']+=want
        totals['missing_bars']+=gap
        totals['valid_required_ohlcv']+=ok
        totals['compared_cells']+=len(factors)
        totals['price_differences']+=comparable['different']
        totals['exact_cells']+=comparable['exact']
    return dict(**totals,calendar_days_expected=len(days),formula_sessions=len(required),frozen_price_fields=len(next(iter(hist.values()))))
def actions(db,src,tables,v,times,records,inside):
    start=times['input_sessions'][0]
    cutoff=times['cutoff'][:10]
    years=range(int(start[:4]),int(cutoff[:4])+1)
    files=[getfile(src,tables,'actions',year,v) for year in years]
    table(db,'actions',files,'ticker,date as day,action,name,contraticker,contraname,value',
       'where date between ? and ? and (ticker in (select ticker from required where not outlier) or contraticker in (select ticker from required where not outlier))',[start,cutoff])
    # All matches are vendor-key leads, never literal proof of an in-time event or ownership.
    affected=defaultdict(list)
    rows=db.execute("""select r.sid,a.day,a.action,a.value,a.ticker=r.ticker direct_key,
        a.ticker,a.name,a.contraticker,a.contraname
        from actions a join required r on a.ticker=r.ticker or a.contraticker=r.ticker
        where not r.outlier order by all""").fetchall()
    labels={'cash_distribution':{'dividend'},'split':{'split','adrratiosplit'},
        'exit_or_rights':{'delisted','bankruptcyliquidation','regulatorydelisting','voluntarydelisting','acquisitionby',
                        'acquisitioncash','acquisitionstock','acquisitionelectcash','acquisitionelectstock','mergerfrom'},
        'spinoff':{'spinoff','spinoffdividend','spunofffrom'},
        'identity_or_venue':{'listed','exchangefrom','exchangeto','namechangefrom','namechangeto','tickerchangefrom','tickerchangeto',
           'spacmerger','spacunitseparation','mergerto'}}
    for sid,day,action,val,direct,ticker,name,other,othername in rows:
        require(sid in inside and start<=day<=cutoff,'forward or foreign event')
        cat=next((k for k,items in labels.items() if action in items),'other')
        flag='counterparty_only' if not direct else cat
        uid=sha(encode([day,action,ticker,name,other,othername]))
        affected[sid].append([flag,uid,sha(encode(val))])
    all_counts=Counter()
    impacted=Counter()
    for sid in inside:
        data=affected.get(sid,[])
        counts=Counter(d[0] for d in data)
        all_counts.update(counts)
        impacted.update(counts.keys())
        records[sha(sid.encode())]['events']=dict(categories=dict(counts),
          keys_digest=sha(encode(sorted(data))),repeated_key=len({d[1] for d in data})!=len(data),
          coverage='no_match_unverified' if not data else 'observed_not_certified',asof_available=False)
    return dict(window=[start,cutoff],event_links=dict(all_counts),affected_ids=dict(impacted),any_link=len(affected),
               unmatched_unknown=len(inside)-len(affected),excludes_forward_events=True)
