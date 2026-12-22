"""Replay R2 from physical receipts. Independent ROC/midrank and direct-weight NATR check."""
from collections import defaultdict,Counter
from pathlib import Path
from fractions import Fraction as F
from itertools import groupby
from decimal import Decimal
import csv,gzip,math
from center import guard,M,check,external_output_lock,sha,read,write
from trial_v32 import EVENT,task_check,record,clock
from second_trial_v321 import SRC,SNAP,REPORT,OUT
from trial_risk_v32 import frame,CAL,SEED,sources,eligibility,series,calc,independent
from verify_trial_v32 import rows,scores
from show_trial_v32 import TestLinks
from normalize import connect

CODE=Path(__file__).resolve()
VERIFY=OUT/('独立核对-'+sha(CODE)[:12]+'.json')


def check_risk(db,bundle,doc,files,pool,pins):
    with gzip.open(CAL,'rt') as f:
        days=[r['session_date'] for r in csv.DictReader(f) if SEED<=r['session_date']<=doc['signal']]
    old,_,prior=sources(db,'short',doc,files,pins,days)
    recent=[bundle[d]['path'] for d in doc['days']]
    changed=dict(files)
    for k in ['tickers','actions']:changed[k+'.zip']=Path(bundle[k]['path'])
    blocked,splits=eligibility(db,'short',doc,changed,pool,prior,pins,old,recent)
    todo={t for t in pool if not blocked[t]}
    replay={}
    for t,g in groupby(series(db,old,recent,todo),lambda r:r[0]):
        bars=list(g)
        x=calc(bars,days,doc['cutoff'][:10],splits[t])
        if x[2] is not None:
            val=independent(bars)
            check(abs(x[2]-val)<1e-8,'Wilder '+t)
            replay[t]=val
        else:blocked[t].add(x[0])
    risk=rows(OUT/'波动变化.csv')
    check(len(risk)==len(pool) and {r['代码'] for r in risk}==pool.keys(),'risk scope')
    maxdiff=0
    for r in risk:
        t=r['代码']
        check(r['永久ID']==pool[t]['security_id'],'ID')
        if t in replay:
            maxdiff=max(maxdiff,abs(replay[t]-float(r['新NATR14%'])))
        else:
            check(not r['新NATR14%'] and r['状态']=='，'.join(sorted(blocked[t] or {'无历史行情'})),'reason '+t)
    check(maxdiff<1e-8,'risk scores')
    return replay,maxdiff,len(days)


def compare(db,files,pages,days):
    raw=[pages[d]['path'] for d in days]
    old=[str(files[d+'.csv']) for d in days]
    columns='high low close closeadj volume lastupdated'.split()
    query="""select coalesce(a.ticker,b.ticker),coalesce(a.date,b.date)
      from read_csv(?,all_varchar=true) a full join read_csv(?,all_varchar=true) b using(ticker,date)
      where a.ticker is null or b.ticker is null or """+' or '.join('a.'+k+' is distinct from b.'+k for k in columns)
    changes=db.execute(query,[old,raw]).fetchall()
    diff=rows(OUT/'行情变更.csv')
    check(len(changes)==len(diff)==len(set(changes)) and set(changes)=={(r['代码'],r['日期']) for r in diff},'input differences')
    return len(changes)


def independent_roc(db,days,pages,pool):
    events=defaultdict(set)
    path=EVENT.parent/'截止前已收事件.parquet'
    check(sha(path)==read(EVENT)['files'][path.name],'events')
    for t,k in db.execute("""select symbol,event from read_parquet(?) where slot='pending'
              and effective_day between ? and ? and event in ('Issue Suspensions','Name/Symbol Changes','Security Additions')""",
              [str(path),days[0],days[-1]]).fetchall():events[t].add(k)
    items=rows(OUT/'输入明细.csv')
    check(len(items)==len(pool) and {r['代码']:r['永久ID'] for r in items}=={t:r['security_id'] for t,r in pool.items()},'universe')
    bars={(r['ticker'],d):r for d in days for r in rows(Path(pages[d]['path']))}
    stats={}
    reasons={}
    for row in items:
        t,s=row['代码'],row['永久ID']
        info=pool[t]
        alerts=events[t]|(set(info['actions'])-{'relation','dividend','sicchangeto','sicchangefrom'})
        check(sorted(alerts)==list(filter(None,row['事件'].split(','))),'event list')
        why=[]
        if info['vendor_exchange']!='NASDAQ' or info['vendor_delisted']!='N':why.append('证券资格冲突')
        if t=='GM':why.append('市场沿革另核，本次保守隔离')
        if alerts-{'split'}:why.append('身份或公司行动待核')
        if info['vendor_first_price_date']>days[-1]:why.append('上市时间待核')
        if 'split' in alerts:why.append('拆股调整待核')
        for d in days:
            x=bars.get((t,d))
            check(row[d]==(x['close'] if x else ''),'close')
            if d not in (days[0],days[-1]):continue
            if x is None:why.append('缺行情 '+d)
            elif not x['lastupdated'] or x['lastupdated']>'2026-12-16' or not all(x[k] for k in ('close','high','low','volume')) or not 0<Decimal(x['low'])<=Decimal(x['close'])<=Decimal(x['high']):why.append('价格或时间异常 '+d)
            elif Decimal(x['volume'])<=0:why.append('无成交 '+d)
        if why:reasons[s]='，'.join(why)
        else:
            p0,p1=[F(bars[t,d]['close']) for d in (days[0],days[-1])]
            stats[s]=(p1-p0)*100/p0
    return stats,reasons


def audit():
    task_check()
    guard(VERIFY)
    check(sha(REPORT)=='3ba29298d3ef4866cdcc3b3a806ad56a146611782da9f305e6420e4dcc5a928d','R2')
    info=read(REPORT)
    for p,h in info['pins'].items():check(sha(Path(p))==h,p)
    for p,h in info['files'].items():check(sha(OUT/p)==h,p)
    check(not info['formal'] and not info['returns_read'] and info['grade']=='C','grade')
    pins={}
    folder,doc,files,_=frame('short',pins)
    snap=read(SNAP)
    pages=read(SRC/'收件.json')['pages']
    pool={r['symbol']:r for r in snap['rows'] if r['decision']=='ELIGIBLE_OBSERVED'}
    union=rows(OUT/'联合清单.csv')
    check(len(union)==5599 and [(r['代码'],r['初筛状态']) for r in union]==[(r['symbol'],r['decision']) for r in snap['rows']],'union')
    with connect() as db:
        diffs=compare(db,files,pages,doc['days'])
        roc,missing=independent_roc(db,doc['days'],pages,pool)
        print('ROC',len(roc),'missing',len(missing),'diff',diffs,flush=True)
        risks,error,n=check_risk(db,pages,doc,files,pool,pins)
    check(len(roc)==2515 and len(missing)==121 and len(risks)==1054,'counts')
    results={}
    for variant,direction in [('roc10_trend',1),('roc10_reversal',-1)]:
        table=rows(OUT/(variant+'.csv'))
        top=rows(OUT/(variant+'-Top20.csv'))
        old=rows(folder/(variant+'.csv'))
        check(len(table)==len(pool) and {r['永久ID'] for r in table}==set(roc)|set(missing),'board')
        check(table[:20]==top and [r['永久ID'] for r in top]==[r['永久ID'] for r in old[:20]],'top')
        for row in table:
            s,t=row['永久ID'],row['代码']
            check(pool[t]['security_id']==s and row['信号日']==doc['signal'],'ID')
            if t in risks:check(abs(float(row['快照NATR14%'])-risks[t])<1e-8,'risk')
            else:check(not row['快照NATR14%'],'unknown')
            if s in missing:check(not row['名次'] and not row['ROC10%'] and row['入榜依据或未评分原因']==missing[s],'missing')
            else:check(abs(F(row['ROC10%'])-roc[s])<=F(1,10**8),'value')
        for hold,pos,score in [(False,'名次','百分位得分'),(True,'暂缓后名次','暂缓后百分位')]:
            exclude={r['永久ID'] for r in table if hold and r['类别疑点']}
            values={s:x*direction for s,x in roc.items() if s not in exclude}
            metric=scores(values)
            order=sorted(values,key=lambda s:(-values[s],s))
            check(order[:20]==[r['永久ID'] for r in top],'sensitivity')
            for row in table:
                s=row['永久ID']
                if s in metric:
                    check(order[int(row[pos])-1]==s and abs(F(row[score])-F(metric[s],len(order)))<=F(1,10**8),'rank')
                else:check(not row[pos] and not row[score],'not eligible')
        results[variant]=sum(1 for r in table if r['名次']!=r['初版名次'])
        check(results[variant]==info['boards'][variant]['changed'],'movement')
    parser=TestLinks()
    parser.feed((OUT/'短线双榜.html').read_text())
    check(parser.count==42 and len(parser.links)==8 and all((OUT/p).is_file() for p in parser.links),'offline links')
    result=dict(code=sha(CODE),source=sha(REPORT),pins=pins,changes=diffs,rank_changes=results,risk_n=len(risks),sessions=n,
        max_error=error,scored=len(roc),withheld=len(missing),grade='C',formal=False,returns_read=False,
        scope='按已观测身份及既有证券事件警报核实两次收件。SQL 全字段差异、分数与缺口、风险从种子日重算。未验证截止最终性。')
    if not VERIFY.exists():write(VERIFY,result)
    check(read(VERIFY)==result,'readback')
    record('07T.short',VERIFY)
    print(VERIFY,sha(VERIFY),len(risks),n,error,results)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):audit()
