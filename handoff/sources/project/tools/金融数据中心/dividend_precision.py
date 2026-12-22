"""Independent decimal arithmetic sensitivity check, using unrounded source text."""
from center import guard,O,M,now,read,write,sha,check,external_output_lock
from quality import Q
from normalize import connect
from pathlib import Path
from decimal import Decimal as D,getcontext
from collections import Counter
getcontext().prec=70
def run():
    ref=read(O/'05_检索与数据接口/候选目录.json')
    src=read(Q/'Q08_distributions.json')
    check(sha(Path(ref['path']))==ref['sha256']==src['catalog'] and sha(Path(src['file']))==src['sha256'],'input')
    with connect() as db:
        q=db.execute
        q(f"""attach '{ref['path']}' as a (read_only)""")
        q("set search_path='a.candidate,main'")
        q(f"""create temp view events_replay as select * from read_parquet('{src['file']}')""")
        gaps=q("""select r.ticker,r.date,r.cash_n,r.spin_n,r.split_ratio,t.firstpricedate,t.lastpricedate,
          case when t.ticker is null then 'NO_MASTER' when r.date<t.firstpricedate then 'BEFORE_SERIES'
          when r.date>t.lastpricedate then 'AFTER_SERIES' else 'IN_WINDOW' end classification
          from events_replay r left join tickers t on t.ticker=r.ticker and t."table" in ('stocks','funds')
          where r.product is null order by 1,2""").fetchall()
        check(len(gaps)==q("select count(*) from events_replay where product is null").fetchone()[0],'gap count')
        q("create temp table suspect as select * from events_replay where cash_screen='RESIDUAL'")
        rows=[]
        for t in ('stocks','funds'):
            rows+=q(f"""select s.ticker,s.date,s.prior_day,b.close,b.closeadj,c.close,c.closeadj,d.value
            from suspect s join {t} b on s.ticker=b.ticker and s.prior_day=b.date
            join {t} c on s.ticker=c.ticker and s.date=c.date
            join actions d on s.ticker=d.ticker and s.date=d.date and d.action='dividend'
            where s.product='{t}' order by 1,2""").fetchall()
        check(len(rows)==len(set(r[:2] for r in rows))==src['cash']['RESIDUAL'],'coverage')
    tests=[]
    for ticker,day,prev,*values in rows:
        p,a,x,b,c=map(D,values)
        e=D('0.0005')
        # If the displayed price could be rounded to a mill, bound the products without division.
        lo=(a-e)*(x-e+c)-(b+e)*(p+e)
        hi=(a+e)*(x+e+c)-(b-e)*(p-e)
        lp=(a-e)*(x-e)-(b+e)*(p+e-c)
        hp=(a+e)*(x+e)-(b-e)*(p-e-c)
        status='SMALL_INPUT' if min(a,b,p-c,x)<=e else 'EX_POSSIBLE' if lo<=0<=hi else 'PRIOR_POSSIBLE' if lp<=0<=hp else 'OUTSIDE'
        tests.append(dict(ticker=ticker,date=day,prior=prev,values=values,relative_ex_error=str(abs(a*(x+c)-b*p)/(a*(x+c))),ex_bounds=[str(lo),str(hi)],prior_bounds=[str(lp),str(hp)],state=status))
    summary=dict(Counter(t['state'] for t in tests))
    gaps_summary={k:dict(Counter(g[-1] for g in gaps if g[i])) for k,i in [('cash',2),('spin',3),('split',4)]}
    import csv,gzip
    cal=Path('因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz')
    check(sha(cal)==read(cal.parent/'calendar_provenance.json')['sha256'],'calendar')
    with gzip.open(cal,'rt') as f:days={x['session_date'] for x in csv.DictReader(f)}
    lower,upper=min(days),max(days)
    calendar=dict(sha256=sha(cal),source=str(cal.resolve()),scope='reference sessions only',counts=dict(Counter('OUTSIDE_CALENDAR' if not lower<=g[1]<=upper else 'SESSION' if g[1] in days else 'NON_SESSION' for g in gaps if g[2] and g[-1]=='IN_WINDOW')))
    dest=Q/'dividend_review_details.json'
    write(dest,dict(values=['prior_close','prior_adjusted','current_close','current_adjusted','cash'],tests=tests,gap_columns=['ticker','date','cash_n','spin_n','split_ratio','first','last','reason'],gaps=gaps))
    check(read(dest)['tests']==tests and [tuple(r) for r in read(dest)['gaps']]==gaps,'readback')
    write(Q/'Q08_precision.json',dict(at=now(),catalog=ref['sha256'],status='PARTIAL',source=src['sha256'],file=str(dest),sha256=sha(dest),results=summary,calendar=calendar,gaps=gaps_summary,scope='Sensitivity only +/-0.0005 in both prices and both adjusted closes, fixed reported dividend. Possible does not prove rounding. No corrections.'))
    print(summary,gaps_summary)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'跨表.lock'):run()
