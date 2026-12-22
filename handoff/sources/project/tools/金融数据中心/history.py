"""Candidate intervals only. A vendor listing date need not be an observed trade."""
from pathlib import Path
from collections import defaultdict
from datetime import date,timedelta
from center import O,M,read,sha,guard,now,write,check,external_output_lock
from normalize import connect
from quality import Q

def chain(events,old,new):
    changes=[]
    for day,e in sorted(events.items()):
        if old not in e and new not in e:continue
        if len(e[old])!=1 or len(e[new])!=1:return None
        x,y=e[old][0],e[new][0]
        if not x or not y or 'N/A' in (x,y) or (changes and changes[-1][2]!=x):return None
        changes.append((day,x,y))
    return changes

def at(changes,day,fallback):
    if changes is None:return None
    if not changes:return fallback
    for effective,prior,new in changes:
        if day<effective:return prior
    return changes[-1][2]

def run():
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256'],'catalog drift')
    with connect() as d:
        q=d.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        q("set search_path='src.candidate,main'")
        q("""create temp table bars as select 'stocks' product,ticker,date from stocks
             union all select 'funds',ticker,date from funds""")
        masters=q("""select product,ticker,permaticker,exchange,firstpricedate,lastpricedate,a,b
            from (select product,ticker,min(date) a,max(date) b from bars group by all)
            full join (select "table" product,* from tickers where "table" in ('stocks','funds'))
            using(product,ticker) order by product,ticker""").fetchall()
        check(len({r[1] for r in masters})==len(masters) and all(r[2] and r[6] and r[7] for r in masters),'master coverage')
        actions=defaultdict(lambda:defaultdict(lambda:defaultdict(list)))
        for t,day,k,val in q("""select ticker,date,action,case when action like 'exchange%' then contraname else contraticker end
            from actions where action in ('listed','delisted','exchangefrom','exchangeto','tickerchangefrom',
            'tickerchangeto','spacmerger','spacunitseparation','mergerfrom','mergerto','namechangeto','acquisitionstock','acquisitioncash','acquisitionof','acquisitionby')""").fetchall():
            actions[t][day][k].append(val)
        rows=[]
        for prod,t,p,ex,f,l,a,b in masters:
            events=actions[t]
            aliases=chain(events,'tickerchangefrom','tickerchangeto')
            venues=chain(events,'exchangefrom','exchangeto')
            limits=[a]+sorted(day for day in events if a<day<=b)+[(date.fromisoformat(b)+timedelta(days=1)).isoformat()]
            flags=[]
            if a!=f or b!=l:flags.append('PRICE_EDGE')
            if aliases is None or (aliases and aliases[-1][2]!=t):flags.append('SYMBOL_CHAIN')
            if venues is None:flags.append('VENUE_CHAIN')
            if venues==[]:flags.append('VENUE_SNAPSHOT_ONLY')
            if any(any(k.startswith(('spac','merger','acquisition')) for k in e) for e in events.values()):flags.append('CORPORATE_REVIEW')
            for day,e in events.items():
                if 'listed' in e and (day!=a or e['listed']!=[at(aliases,day,t)]):flags.append('LISTING_REVIEW')
                if 'delisted' in e and day!=b:flags.append('DELISTING_REVIEW')
            for lo,hi in zip(limits,limits[1:]):
                rows.append((prod,t,p,lo,hi,at(aliases,lo,t),at(venues,lo,ex),','.join(sorted(events.get(lo,{}))),','.join(sorted(set(flags)))))
        cols='product ticker permaticker valid_from end_exclusive historical_symbol venue_hint events flags'.split()
        q('create temp table segments as select '+','.join('unnest(?::varchar[]) as '+c for c in cols),[list(x) for x in zip(*rows)])
        dest=Q/'historical_identity.parquet'
        tmp=dest.with_suffix('.part')
        q(f"""copy (select s.*,exists(select 1 from segments x where x.historical_symbol=s.historical_symbol
             and (x.product,x.permaticker)<>(s.product,s.permaticker) and x.valid_from<s.end_exclusive
             and s.valid_from<x.end_exclusive) as has_overlap,'HOLD' as eligibility from segments s order by product,ticker,valid_from)
             to '{tmp}' (format parquet,compression zstd)""")
        q(f"create temp table replay as select * from read_parquet('{tmp}')")
        check(q("""select count(*) from (select *,lag(end_exclusive) over(partition by product,ticker order by valid_from) prev from replay)
            where valid_from>=end_exclusive or prev<>valid_from or eligibility<>'HOLD'""").fetchone()[0]==0,'interval gap')
        total,matched=q("""select count(*),count(r.permaticker) from bars b left join replay r on b.product=r.product
            and b.ticker=r.ticker and b.date>=r.valid_from and b.date<r.end_exclusive""").fetchone()
        check(total==matched==q('select count(*) from bars').fetchone()[0],'mapping')
        stats=q("""select count(*),count(distinct ticker) filter(has_overlap),count(distinct ticker) filter(flags like '%SYMBOL_CHAIN%'),
            count(distinct ticker) filter(flags like '%VENUE_CHAIN%'),count(distinct ticker) filter(flags like '%CORPORATE_REVIEW%') from replay""").fetchone()
        check(stats[0]==len(rows),'size')
        for t,day,sym in [('META','2022-06-08','FB'),('META','2022-06-09','META'),('FB','2025-06-26','FB'),('EVRL','2024-07-16','MACIU'),('EVRL','2024-07-17','MACI')]:
            check(q("select historical_symbol from replay where ticker=? and valid_from<=? and end_exclusive>?",[t,day,day]).fetchall()==[(sym,)],'alias replay '+t)
        overlaps=q("""select a.historical_symbol,a.ticker,a.permaticker,b.ticker,b.permaticker,
            greatest(a.valid_from,b.valid_from),least(a.end_exclusive,b.end_exclusive)
            from replay a join replay b on a.historical_symbol=b.historical_symbol and a.ticker<b.ticker
            and a.valid_from<b.end_exclusive and b.valid_from<a.end_exclusive order by all""").fetchall()
        broken=q("""with pairs as (select ticker,date,max(contraname) filter(action='exchangefrom') prior_venue,
            max(contraname) filter(action='exchangeto') new_venue from actions where action in ('exchangefrom','exchangeto') group by all),
            seq as (select *,lag(new_venue) over(partition by ticker order by date) prev from pairs)
            select ticker,date,prev,prior_venue,new_venue from seq where prev<>prior_venue order by all""").fetchall()
        guard(Q)
        tmp.replace(dest)
        report=dict(at=now(),catalog=ref['sha256'],status='PARTIAL',file=str(dest),sha256=sha(dest),mapped_quotes=matched,overlaps_exclusive_end=overlaps,venue_breaks=broken,
            securities=len(masters),intervals=stats[0],overlapping_symbols_securities=stats[1],symbol_chain_review=stats[2],venue_chain_review=stats[3],corporate_review=stats[4],
            scope='Observed quote windows only. Effective dates may be estimated. No historical eligibility inferred.')
        write(Q/'Q03_intervals.json',report)
        print(report)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'身份.lock'):run()
