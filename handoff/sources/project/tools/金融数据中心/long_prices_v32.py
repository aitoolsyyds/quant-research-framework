"""07T price replay from unadjusted closes and ex-date cash flows. Never changes ranks."""
import csv
import gzip
from collections import Counter, defaultdict
from decimal import Decimal as D,localcontext
from fractions import Fraction as F
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

from center import M, sha, check, guard, read, write, external_output_lock
from normalize import connect
from trial_risk_v32 import frame, CAL
from trial_v32 import task_check, csvfile, TARGET, rank, bind, record
from verify_trial_v32 import rows

SCRIPT=Path(__file__).resolve()
EPS=D('0.0005')


def compare_month(start,end,factor):
    # Feasibility under an assumed ±0.0005 adjusted-close display interval, not vendor accuracy.
    return abs(factor*start-end) <= EPS*(1+factor)


def path_test(bars,calendar,months,actions,scored):
    by_day=defaultdict(list)
    for day,kind,value in actions:
        by_day[day].append((kind,D(value)))
    reasons=set()
    if [r[1] for r in bars]!=calendar:
        return '日历缺口',None,None,[],[]
    if by_day.keys()-set(calendar):
        reasons.add('事件日不在日历')
    ratio=D(1)
    previous=D(1)
    checks=[]
    events=[]
    for i,(_,day,raw,close,adj,updated) in enumerate(bars):
        if not all((raw,close,adj,updated)) or not day<=updated<='2026-11-30':
            return '行情版本缺口',None,None,[],[]
        raw,close,adj=map(D,(raw,close,adj))
        if min(raw,close,adj)<=0:
            return '价格非正',None,None,[],[]
        if scored and raw!=close:
            reasons.add('普通收盘与未复权收盘不一致')
        if i:
            cash=[a for k,a in by_day[day] if k=='dividend']
            splits=[a for k,a in by_day[day] if k=='split']
            if len(splits)>1 or len(cash)>1 or (cash and splits):
                reasons.add('多事件口径待核')
            observed=last_raw*close/(last_close*raw)
            step=splits[0] if splits else D(1)
            if step<=0 or abs(observed/step-1)>D('.002'):
                reasons.add('拆股倍率待核')
            if cash and (cash[0]<0 or raw!=close):
                reasons.add('股息单位待核')
            div=sum(cash,D(0))
            if cash or splits:
                events.append([day,str(last_raw),str(raw),str(close),str(div),str(step),str(observed)])
            ratio*=step*(raw+div)/last_raw
        if day in months:
            if i:
                relative=ratio/previous
                fits=compare_month(last_adj,adj,relative)
                checks.append([prev_month,day,str(last_adj),str(adj),str(relative),int(fits)])
                if not fits:
                    reasons.add('月间差异超出显示精度假设')
            else:
                start=adj
            previous,last_adj,prev_month=ratio,adj,day
        last_raw,last_close=raw,close
    check(len(checks)==11,'month count')
    if not compare_month(start,adj,ratio):
        reasons.add('首尾差异超出显示精度假设')
    return '，'.join(sorted(reasons)) or '范围内',ratio,adj/start,checks,events


def impact(folder,values,rebuilt):
    stats={}
    table=[['永久ID','代码','动量原名次','动量对照名次','等权原名次','等权对照名次']]
    positions={s:[] for s in values}
    for i,key in [(0,'momentum_12_1'),(2,'equal_weight')]:
        base=[r['永久ID'] for r in rows(folder/(key+'.csv')) if r['名次']]
        order=rank(values,i)[0]
        check(order==base,'stored board drift')
        after=rank(rebuilt,i)[0]
        check(set(order)==set(after),'sensitivity scope')
        before_n={s:j for j,s in enumerate(order,1)}
        after_n={s:j for j,s in enumerate(after,1)}
        for s in positions:
            positions[s].extend([before_n.get(s),after_n.get(s)])
        stats[key]=dict(scored=len(order),moved=sum(before_n[s]!=after_n[s] for s in order),
              top_replaced=len(set(after[:20])-set(base[:20])),
              top_position_changes=sum(a!=b for a,b in zip(after[:20],base[:20])))
    for s in sorted(positions):
        table.append([s,values[s]['t'],*positions[s]])
    return stats,table


def run():
    task_check()
    pins={}
    folder,doc,files,pool=frame('long',pins)
    bind(CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14',pins)
    months=doc['days']
    first,last=months[0],months[-1]
    with gzip.open(CAL,'rt') as f:
        calendar=[r['session_date'] for r in csv.DictReader(f) if first<=r['session_date']<=last]
    check(list({d[:7]:d for d in calendar}.values())==months and calendar==sorted(set(calendar)),'month ends')
    inp={r['永久ID']:r for r in rows(folder/'输入明细.csv')}
    mom=rows(folder/'momentum_12_1.csv')
    gross={r['永久ID'] for r in rows(folder/'gross_profit_assets.csv') if r['名次']}
    include={r['代码']:r for r in mom if r['名次'] or r['入榜依据或未评分原因']=='拆股调整待核'}
    check(len(mom)==len(pool) and len(inp)==len(pool),'denominator')
    stock,actions=[bind(files[k],doc['pins'][str(files[k])],pins) for k in ['stocks.parquet','actions.parquet']]
    events=defaultdict(list)
    summary=[['永久ID','代码','原状态','复算情况','现金事件','拆股事件','原动量%','原价复算%','差异百分点','超界区间数']]
    details=[['永久ID','代码','开始月末','结束月末','起始复权价','结束复权价','区间财富倍数','显示精度假设内']]
    flows=[['永久ID','代码','事件日','前日原价','当日原价','当日收盘','分红','拆股因子','观察到的调整倍率']]
    counts={'scored':Counter(),'held':Counter()}
    old={}
    new={}
    seen=set()
    with connect() as db,localcontext() as ctx:
        ctx.prec=50
        q=db.execute
        for t,d,k,v in q("""select ticker,date,action,value from read_parquet(?) where date>? and date<=?
                and action in ('dividend','split') and ticker in (select unnest(?)) order by ticker,date,action,value""",
                [actions,first,last,sorted(include)]).fetchall():
            events[t].append((d,k,v))
        cursor=q("""select ticker,date,closeunadj,close,closeadj,lastupdated from read_parquet(?)
           where date between ? and ? and ticker in (select unnest(?)) order by ticker,date""",
           [stock,first,last,sorted(include)])
        def stream():
            while batch:=cursor.fetchmany(10000):
                yield from batch
        for t,part in groupby(stream(),lambda x:x[0]):
            r=include[t]
            s=r['永久ID']
            check(t not in seen and pool[t]['security_id']==s and inp[s]['代码']==t,'identity')
            seen.add(t)
            branch='scored' if r['名次'] else 'held'
            bars=list(part)
            status,raw,adj,steps,cash=path_test(bars,calendar,months,events[t],branch=='scored')
            counts[branch][status]+=1
            for row in steps:
                details.append([s,t]+row)
            for row in cash:
                flows.append([s,t]+row)
            divs=sum(kind=='dividend' for day,kind,v in events[t])
            summary.append([s,t,'已评分' if r['名次'] else '拆股隔离',status,divs,len(events[t])-divs,
                str((adj-1)*100) if adj else '',str((raw-1)*100) if raw else '',
                str((raw-adj)*100) if raw and adj else '',sum(not step[-1] for step in steps)])
            if branch=='scored':
                check(adj and abs((adj-1)*100-D(r['动量%'].lstrip("'")))<D('0.00000001'),'score')
                gp=F(inp[s]['毛利USD'].lstrip("'"))/F(inp[s]['总资产USD']) if s in gross else None
                old[s]=dict(t=t,price=F(inp[s][last])/F(inp[s][first])-1,gp=gp)
                exact=F(bars[-1][2])/F(bars[0][2])
                for day,prev,price,close,div,step,observed in cash:
                    exact*=F(step)*(1+F(div)/F(price))
                check(abs(exact-F(raw))<F(1,10**38),'path vs endpoints')
                new[s]=dict(t=t,price=exact-1,gp=gp)
    check(seen==include.keys(),'coverage')
    stats,comparison=impact(folder,old,new)
    code=sha(SCRIPT)
    root=TARGET/('长线复权对照-'+code[:12])
    guard(root)
    with TemporaryDirectory(dir=TARGET) as scratch:
        temp=Path(scratch)/'replay'
        temp.mkdir()
        for name,table in [('逐股复算',summary),('月间价格核对',details),('公司行动',flows),('名次敏感性',comparison)]:
            file=temp/(name+'.csv')
            csvfile(file,table)
            check(len(rows(file))==len(table)-1,'csv')
        report=dict(code=code,inputs=pins,grade='C',formal=False,returns_read=False,dates=months,pool=len(pool),
            days=len(calendar),compared=len(include),categories=counts,impact=stats,
            files={f.name:sha(f) for f in sorted(temp.iterdir())},
            scope='同一供应商内复算。按除息日原价再投资，拆股按股数倍率处理，未独立确认支付或证券身份。复权收盘显示精度假设为正负0.0005，拆股倍率误差提示线0.2%。未评分的拆股样本只作核对。原榜不变。')
        write(temp/'复权回放.json',report)
        guard(root)
        if not root.exists():
            temp.rename(root)
        proof=root/'复权回放.json'
        check(read(proof)==report and all(sha(root/n)==h for n,h in report['files'].items()),'output drift')
        record('03',proof)
        print(root,sha(proof),counts,stats)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()

