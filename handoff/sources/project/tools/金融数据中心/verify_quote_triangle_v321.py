"""Independently check cross-products, trace the two short variants without opening outcomes."""
from decimal import Decimal as D,localcontext
from collections import defaultdict
import csv
from quote_triangle_v321 import (DEST,RESULT,HERE,OUT,REPORT,RAW,check,read,write,record,external_output_lock,M,connect,
    guard,Path,sha,bind,inputs,TemporaryDirectory,csvfile)
from html import escape
CODE=Path(__file__).resolve()
SAVE=DEST/('短线逐窗复验-'+sha(CODE)[:12])
PROOF=SAVE/'独立复验.json'
def review(db):
    pins=inputs(db)
    bind(RESULT,'7cf5ab28c4caf5c74a09b414323315619c01701618a2a031611a62534d7c2965',pins)
    doc=read(RESULT)
    check(sha(HERE)==doc['code'] and not doc['returns_read'] and doc['applied']==0,'sealed')
    for path,h in doc['pins'].items():check(sha(Path(path))==h,path)
    for n,h in doc['files'].items():bind(DEST/n,h,pins)
    db.read_csv(str(DEST/'三组价格对照.csv'),sample_size=-1,dtype={'exact_ratio':'VARCHAR'}).create_view('cmp')
    db.read_csv(str(DEST/'短线前20主期限.csv'),sample_size=-1,dtype={'exact_ratio':'VARCHAR'}).create_view('focus')
    q=db.execute
    actions=defaultdict(list)
    for t,d,f in q("""select ticker,date,value from corp where action='split' order by date""").fetchall():
        actions[t].append((d,D(f)))
    ratios={}
    with (DEST/'合股原件.csv').open(encoding='utf-8-sig') as file:
        for row in csv.DictReader(file):
            key=(row['代码'],row['D007日'])
            check(key not in ratios,'duplicate')
            ratios[key]=int(row['每股对应原股数'])
    check(ratios=={('GEVO','2015-04-21'):15,('GEVO','2017-01-06'):20,('GEVO','2018-06-04'):20,('ATEC','2016-08-25'):12,
         ('IPWR','2019-08-20'):10,('PMTS','2017-12-20'):5,('TNDM','2017-10-10'):10},'anchors')
    todo=q("""select c.ticker,c.dt::varchar,c.sid,s.open,s.high,s.low,s.close,s.closeunadj,
           c.* exclude(ticker,dt,sid) from cmp c join s on c.ticker=s.ticker and c.dt::varchar=s.date order by 1,2""").fetchall()
    check(len(todo)==len({r[:3] for r in todo})==21165,'rows')
    dates=defaultdict(set)
    for t,d,*_ in todo:dates[t].add(d)
    def scan(t,m):
        buf={}
        with (RAW.parent/m/(t+'.csv')).open(encoding='ascii') as f:
            for line in f:
                m1,d1,y=line.split(',',1)[0].split('/')
                day=y+'-'+m1.zfill(2)+'-'+d1.zfill(2)
                if day in dates[t]:
                    check(day not in buf,'duplicate day')
                    buf[day]=list(map(D,line.split(',')[1:]))
        return buf
    prev=None
    flags=[]
    with localcontext() as ctx:
        ctx.prec=170
        for t,d,sid,o,h,l,c,u,*ref in todo:
            if prev!=t:
                sp,raw=scan(t,'split'),scan(t,'raw')
                prev=t
            x=list(map(D,[o,h,l,c]))
            y,z=sp[d],raw[d]
            factor=D(1)
            n=1
            for dt,f in actions[t]:
                if dt>d:
                    factor*=f
                    n*=ratios.get((t,dt),1)
            # Pairwise intersection of intervals using multiplication only.
            a=[(p-D('0.005'),p+D('0.005'),r) for p,r in zip(y[:4],z[:4])]
            shared=all(low*j<=high*i for low,_,i in a for _,high,j in a)
            vol=shared and all(low*(y[4]-1)<=z[4]*i<=high*(y[4]+1) for low,high,i in a)
            basis=[v*factor for v in x]
            bits=sum(1<<i for i in range(4) if 100*abs(basis[i]-z[i])>z[i])
            gap=abs(x[0]-n*z[0]) if n>1 else abs(basis[0]-z[0])
            calc=[shared,vol,bits%2==0,bits in (0,8),abs(D(u)-z[3])*100<=z[3],abs(x[3]-y[3])*100<=y[3],
                abs(y[0]*z[3]-z[0]*y[3])<=D('.005')*z[3],'1/'+str(n) if n>1 else None,
                gap*100<=z[0]*(n if n>1 else 1),gap==0,n>1]
            check(calc==ref[:-1],t+' '+d+' '+str((calc,ref)))
            outside=not (z[2]<=basis[0]<=z[1] and basis[2]<=z[0]<=basis[1])
            flags.append([sid,d,bits,outside])
    db.execute('create temp table rec(sid bigint,dt date,bits integer,outside boolean)')
    db.executemany('insert into rec values (?,?,?,?)',flags)
    check(q("""select count(*) from rec join a using(sid,dt) join cmp c using(sid,dt)
      where rec.bits=a.raw_residual and c.zero_primary=a.primary_zero and c.ticker=a.ticker""").fetchall()==[(21165,)],'comparison')
    return pins

def overlap(db,td):
    q=db.execute
    q("""create temp table tags as select c.*,r.bits,r.outside,case
        when bits=1 then '仅开盘超限' when bits%2=1 then '开盘与其他价格超限'
        when c.zero_primary then '主源无量' when bits=0 then '原价四项均在范围内'
        else '开盘相符但其他价格超限' end category
        from cmp c join rec r using(sid,dt)""")
    q("""create temp table refs as
        select signal_day,horizon,reason,cohort,sid,r1,r2,t1 dt,'进入' leg from source where freq='short' and p1=3
        union all select signal_day,horizon,reason,cohort,sid,r1,r2,t2,'退出' from source where freq='short' and p2=3""")
    q("""create temp view keyset as select * from tags where (sid,dt) in (select sid,dt from refs
       where horizon=1 and reason='IN_PERIOD' and (r1<=20 or r2<=20))""")
    check(q("""select count(*),countif(bits=1),countif(bits%2=1),countif(nominal_open),countif(issuer_split),
        countif(zero_primary) from keyset""").fetchall()==[(595,279,348,247,163,8)],'priority')
    check(not q("""select 1 from keyset full join focus using(sid,dt,ticker) where keyset.bits is null or focus.front is not true""").fetchall(),'roster')
    q("""create temp table expanded as select x.*,r.* exclude(sid,dt),branch,rnk from refs r join tags x using(sid,dt)
       cross join lateral (values('up',r1),('down',r2)) v(branch,rnk) where rnk is not null""")
    q("""create temp table grouped as select branch,horizon,signal_day,sid,rnk,bool_or(bits%2=1) gap,
        bool_or(bits=1) only_o,bool_or(bits%2=1 and bits<>1) multi,bool_or(bits%2=1 and outside) range_gap
        from expanded group by all""")
    q("""create temp table windows0 as with recounted as (select branch,horizon,signal_day,count(*) n,
       countif(rnk<=20) f,countif(rnk<=20 and gap) remain,countif(rnk<=20 and only_o) op,
       countif(rnk<=20 and multi) several,countif(rnk<=20 and range_gap) ranges from grouped group by all)
       select g.branch,g.horizon,g.signal_day,g.cohort,g.reason,g.large_diff,g.top_large_diff,
        coalesce(n,0) all_n,coalesce(f,0) top_n,coalesce(remain,0) pending,coalesce(op,0) single_n,
        coalesce(several,0) multiple_n,coalesce(ranges,0) range_n
        from (select * from grid where branch in ('up','down')) g full join recounted using(branch,horizon,signal_day)""")
    check(q("""select count(*),count(distinct (branch,horizon,signal_day)),countif(large_diff is distinct from all_n or top_large_diff is distinct from top_n or
       pending>top_n or single_n+multiple_n<pending) from windows0""").fetchall()==[(22128,22128,0)],'all periods')
    q("""copy (select * from windows0 order by branch,horizon,signal_day) to ? (format csv,header)""",[str(td/'逐期对账.csv')])
    q("""copy (select case branch when 'up' then '追涨' else '反转' end 榜单,signal_day 信号日,rnk 名次,
       leg 端点,dt 行情日,sid 永久编号,ticker 目录代码,category 原价对照,e.zero_primary 主源零量,outside 开盘超出对方日内区间,
       a.symbols 历史代码线索,a.venues 场所线索,a.identity_hint 身份提示,a.raw_row 原价行号,a.split_row 复权行号
       from expanded e join a using(sid,dt,ticker) where horizon=1 and reason='IN_PERIOD' and rnk<=20
       order by branch,signal_day,rnk,dt) to ? (format csv,header)""",[str(td/'前20逐次追溯.csv')])
    q("""copy (select ticker,sid,dt,category,zero_primary,outside,count(*) linked,string_agg(distinct branch,'|' order by branch) variants,
        min(rnk) best_rank,min(signal_day) first_signal,max(signal_day) last_signal from expanded
        where reason='IN_PERIOD' and horizon=1 and rnk<=20 and bits%2=1 group by all
        order by zero_primary desc,outside desc,linked desc,best_rank,ticker,dt) to ? (format csv,header)""",[str(td/'未对齐348项.csv')])
    check(q("select count(*) from read_csv_auto(?)",[str(td/'未对齐348项.csv')]).fetchall()==[(348,)],'queue')
    query="""select branch,horizon,count(*),countif(top_n>0),countif(top_n>0 and pending=0),
      countif(pending>0),countif(single_n>0),countif(multiple_n>0),countif(range_n>0)
      from windows0 where reason='IN_PERIOD' group by all order by branch desc,horizon"""
    totals=q(query).fetchall()
    check(len(totals)==8 and all(b==c+d for _,_,a,b,c,d,*e in totals),'totals')
    labels={'up':'追涨','down':'反转'}
    cols='榜单 交易日数 样本内期数 前20存在差异 原价开盘均对齐 仍有差异 仅开盘冲突涉及期数 多价格冲突涉及期数 开盘越界涉及期数'.split()
    display=[[labels[k],*r] for k,*r in totals]
    csvfile(td/'双榜分期.csv',[cols]+display)
    summary=q("""select category,count(*),countif(outside),countif(zero_primary) from keyset group by all order by 2 desc""").fetchall()
    page="""<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
    <title>短线双榜 · 开盘依据</title><style>body{max-width:980px;margin:5vh auto;padding:0 20px;font:16px/1.7 system-ui;color:#173142}
    table{width:100%;border-collapse:collapse;text-align:right;font-size:15px}td,th{padding:9px;border-bottom:1px solid #dce5e9}
    th{background:#ecf3f4}td:first-child,th:first-child{text-align:left}a{color:#006361}section{overflow:auto}h2{font-size:19px;margin-top:32px}</style>
    <small>V3.2.1　/　2026-12-16　/　仅用于研究核验</small><h1>短线双榜的历史开盘价核对</h1>
    <p>2015–2023 年开发和比较段。按前 20 名的进出日去重，同一证券同一天仅计一次。初次比较复权开盘价有 595 项相差超过 1%。按公司行动折回原价后，247 项回到 1% 以内，348 项仍超限。未替换价格，未查看收益。</p>"""
    def table(head,rows):
        return '<section><table>'+''.join('<tr>'+''.join(f'<{tag}>{escape(str(x))}</{tag}>' for x in row)+'</tr>' for tag,row in [('th',head)]+[('td',r) for r in rows])+'</table></section>'
    page+='<h2>1 个交易日主期限 · 595 个证券日</h2>'+table(['对照结果','证券日','开盘超出对方高低范围','主源零量'],summary)
    page+='<p>越界和零量可能重叠。仅开盘冲突指最高、最低、收盘三项均在 1% 以内。越界按两家开盘各自与对方日内高低价直接比较，未容许舍入误差，仅供定位。</p><h2>按信号日期统计</h2>'+table(cols,display)
    page+='<p>同一天可以涉及两类冲突，各列不能相加。按原价对齐只核对原先超限的开盘项，不能证明全池、可交易性或策略有效。全期另见逐期对账，含跨界和回顾段。</p>'
    page+=' · '.join('<a href="'+link+'">'+link.split('.')[0]+'</a>' for link in ['未对齐348项.csv','前20逐次追溯.csv','逐期对账.csv','双榜分期.csv','../合股原件.csv'])+'</html>'
    (td/'短线开盘核对.html').write_text(page,encoding='utf-8')
    return display,[list(row) for row in summary]
if __name__=='__main__':
    guard(SAVE,4<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=DEST) as tmp:
        td=Path(tmp)
        pins=review(db)
        summary,dates=overlap(db,td)
        proof=dict(code=sha(CODE),pins=pins,files={p.name:sha(p) for p in td.iterdir()},windows=22128,days=21165,
           in_period=summary,front=dates,formal=False,applied=0,returns_read=False,labels_released=0)
        write(td/PROOF.name,proof)
        if not SAVE.exists():td.rename(SAVE)
        check(read(PROOF)==proof and all(sha(SAVE/k)==h for k,h in proof['files'].items()),'receipt')
        record('04',PROOF)
        print(PROOF,sha(PROOF),summary,dates)

