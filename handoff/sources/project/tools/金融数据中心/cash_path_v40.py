"""Development-only cash dividend diagnostic. Do not read the exit day's close to reinvest cash."""
import csv,math
from decimal import Decimal as Dec
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import defaultdict
from returns_v40 import guard,external_output_lock,M,connect,check,read,write,sha,now,METHODS,inputs
from verify_returns_v40 import X
CODE=Path(__file__).resolve()
DEST=X/('分红情景-'+sha(CODE)[:12])
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    path=X/'运行回执.json'
    check(sha(path)=='29cf0a5622d2e8a062cb635c65389a80d3b51a2c647319e54b97879e607db1dc','run')
    pins[str(path)]=sha(path)
    for k in ['同池逐股.parquet','逐期对照.csv']:
        check(sha(X/k)==read(path)['files'][k],k)
    db.read_parquet(str(X/'同池逐股.parquet')).create_view('p')
    db.read_csv(str(X/'逐期对照.csv')).create_view('periods')
    q=db.execute
    q("""create temp table cash as select ticker,date::date dt,count(*) payments,sum(value::decimal(36,15)) amount
          from actions where action='dividend' group by 1,2""")
    q("""create temp table held as select p.lane,p.d,p.sid,p.ticker,p.en,p.ex,p.price_r,p.op1,p.op2,p.status,
       cash.dt,cash.amount,cash.payments,cash.dt=p.ex on_exit,events like '%split%' split_flag,
       case when cash.dt<p.ex then try_cast(s.close as double) end exday_close,
       case when cash.dt<p.ex then try_cast(s.volume as double) end exday_volume
       from p join cash on cash.ticker=p.ticker and cash.dt>p.en and cash.dt<=p.ex
       left join stocks s on s.ticker=cash.ticker and s.date=cash.dt::varchar and cash.dt<p.ex""")
    check(not q("""(select lane,d,sid from p where div_due except select lane,d,sid from held)
       union all (select lane,d,sid from held except select lane,d,sid from p where div_due)""").fetchall(),'event coverage')
    q("""create temp table paths as with flows as (
          select *,case when status<>'OK' then 'UNPRICED'
             when split_flag then 'SPLIT_REVIEW' when payments<>1 or amount<=0 or amount is null then 'CASH_REVIEW'
             when on_exit then 'EXIT_CASH'
             when exday_close>0 and exday_volume>0 and isfinite(exday_close) and isfinite(exday_volume) then 'REINVEST'
             else 'CLOSE_REVIEW' end rule from held)
       select *,case when rule='EXIT_CASH' then amount/op2 when rule='REINVEST' then amount/exday_close end factor_delta
       from flows""")
    q("""create temp table extra as select lane,d,sid,count(*) n, countif(factor_delta is null) held_out,
        case when count(factor_delta)=count(*) then max(op2)/max(op1)*(product(1+factor_delta)-1) end increment
        from paths group by 1,2,3""")
    q("""create temp table dist as select p.lane,p.d,p.sid,p.ticker,p.cm,p.cg,p.eq,p.up_r,p.down_r,p.price_r,
         p.div_due,if(p.div_due,e.increment,0.0) as cash_increment
         from p left join extra e using(lane,d,sid)""")
    q("""create temp table daily as with scope as (
       select lane,d,count(*) n,countif(div_due) dividend_n,
        countif(div_due and cash_increment is not null) modeled_n,sum(cash_increment)/count(*) base_cash
        from dist group by 1,2),
       top0 as (select lane,d,method,countif(div_due) selected_n,
         countif(div_due and cash_increment is not null) checked_n,
         sum(cash_increment)/20 selected_cash
         from dist unpivot(pos for method in (cm,cg,eq,up_r,down_r)) where pos<=20 group by 1,2,3)
       select periods.method,periods.d,periods.lane,periods.pool_n,covered,priced,selected_n,checked_n,
         dividend_n,modeled_n,selected_cash,base_cash,contribution_diff,
         contribution_diff+selected_cash-base_cash as known_cash_gap
       from periods join scope using(lane,d) join top0 using(lane,d,method)""")
    check(q("""select count(*),countif(known_cash_gap is null or not isfinite(known_cash_gap)) from daily""").fetchall()==[(3226,0)],'periods')
    for name,tbl,order in [('逐笔分红','paths','lane,d,sid,dt'),('逐期分红','daily','method,d')]:
        q(f"copy (select * from {tbl} order by {order}) to ? (format csv,header)",[str(td/(name+'.csv'))])
    q("copy (select * from dist where div_due order by lane,d,sid) to ? (format csv,header)",[str(td/'分红贡献.csv')])
    stats=q("""select method,sum(selected_n),sum(checked_n),sum(dividend_n),sum(modeled_n),
       avg(selected_cash),avg(base_cash),avg(contribution_diff),avg(known_cash_gap)
       from daily group by 1 order by 1""").fetchall()
    rules=dict(q('select rule,count(*) from paths group by 1').fetchall())
    print(stats,rules)
    return dict(pins=pins,stats=stats,rules=rules)

def verify(td):
    def rows(f):
        with (td/f).open() as fp:yield from csv.DictReader(fp)
    agg=defaultdict(list)
    for x in rows('逐笔分红.csv'):
        check(x['en']<x['dt']<=x['ex']<='2020-12-31','dates')
        check(x['dt']<x['ex'] or not x['exday_close'],'same day close')
        agg[x['lane'],x['d'],x['sid']].append(x)
    amounts=defaultdict(list)
    for r in rows('分红贡献.csv'):
        group=agg.pop((r['lane'],r['d'],r['sid']))
        if not all(x['rule'] in ('EXIT_CASH','REINVEST') for x in group):
            check(not r['cash_increment'],'invalid cash')
            continue
        shares,cash=Dec(1),Dec(0)
        for x in group:
            payout=shares*Dec(x['amount'])
            if x['dt']==x['ex']:cash+=payout
            else:shares+=payout/Dec(x['exday_close'])
        incr=((shares-1)*Dec(x['op2'])+cash)/Dec(x['op1'])
        check(abs(incr-Dec(r['cash_increment']))<Dec('1e-12'),'cash flow')
        amounts[r['lane'],r['d']].append((r,incr))
    check(not agg,'all rows')
    for r in rows('逐期分红.csv'):
        a=amounts[r['lane'],r['d']]
        x=sum(u for row,u in a if row[r['method']] and int(row[r['method']])<=20)/20
        b=sum(u for row,u in a)/int(r['pool_n'])
        check(abs(float(x)-float(r['selected_cash']))<1e-12 and abs(float(b)-float(r['base_cash']))<1e-12,'period cash')

if __name__=='__main__':
    guard(DEST,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not DEST.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                res=run(db,td)
                verify(td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'核对.json',dict(res,at=now(),basis='C 级。仅假设供应商现金事件日为除息日且金额与拆股口径一致。退出日按现金计，其他除息日收盘再投，未核权利和退市结算不补。',formal=False,
                     files={p.name:sha(p) for p in td.iterdir()}))
                guard(DEST)
                td.rename(DEST)
        check(all(sha(DEST/k)==v for k,v in read(DEST/'核对.json')['files'].items()),'readback')
        print(DEST,sha(DEST/'核对.json'))
