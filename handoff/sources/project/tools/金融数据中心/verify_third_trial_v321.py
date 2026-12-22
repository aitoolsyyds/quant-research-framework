"""Replay R3 from physical receipts. Independent ROC/midrank and direct-weight NATR check."""
from collections import defaultdict,Counter
from pathlib import Path
from fractions import Fraction as F
from itertools import groupby
from decimal import Decimal
import csv,gzip,math
from center import guard,M,check,external_output_lock,sha,read,write
from trial_v32 import EVENT,task_check,record,clock
from third_trial_v321 import SRC,SNAP3 as SNAP,REPORT,OUT,CAPTURE,LATEST,REG,bind,KEYS,LABELS,csvfile,CODE as PRODUCER
from tempfile import TemporaryDirectory
from show_trial_v32 import CSS,METHOD
from html import escape
from datetime import datetime,timezone
from time import perf_counter
import os
from trial_risk_v32 import frame,CAL,SEED,sources,eligibility,series,calc,independent
from verify_trial_v32 import rows,scores
from show_trial_v32 import TestLinks
from normalize import connect

CODE=Path(__file__).resolve()
DEST=OUT/('独立复验-'+sha(CODE)[:12])
VERIFY=DEST/'独立复验.json'
INDEX=DEST/'短线双榜.html'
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
    risk=rows(OUT/'波动递推.csv')
    check(len(risk)==len(replay) and {r['代码'] for r in risk}==replay.keys(),'risk scope')
    maxdiff=0
    for r in risk:
        t=r['代码']
        check(r['永久ID']==pool[t]['security_id'],'ID')
        if t in replay:
            maxdiff=max(maxdiff,abs(replay[t]-float(r['新快照风险'])))
        else:raise ValueError(t)
    check(maxdiff<1e-8,'risk scores')
    return replay,maxdiff,len(days)


def compare(db,files,pages,days):
    raw=[pages[d]['path'] for d in days]
    old=[str(files[d+'.csv']) for d in days]
    columns='high low close closeadj volume lastupdated'.split()
    for n in old+raw:
        with Path(n).open(encoding='utf-8-sig') as f:check(next(csv.reader(f))==['ticker','date',*columns],'all quote columns')
    query="""select coalesce(a.ticker,b.ticker),coalesce(a.date,b.date)
      from read_csv(?,all_varchar=true) a full join read_csv(?,all_varchar=true) b using(ticker,date)
      where a.ticker is null or b.ticker is null or """+' or '.join('a.'+k+' is distinct from b.'+k for k in columns)
    changes=db.execute(query,[old,raw]).fetchall()
    diff=rows(OUT/'行情差异.csv')
    check(len(changes)==len(diff)==len(set(changes)) and set(changes)=={(r['代码'],r['日期']) for r in diff},'input differences')
    return len(changes)


def independent_roc(db,days,pages,pool):
    events=defaultdict(set)
    path=EVENT.parent/'截止前已收事件.parquet'
    check(sha(path)==read(EVENT)['files'][path.name],'events')
    for t,k in db.execute("""select symbol,event from read_parquet(?) where slot='pending'
              and effective_day between ? and ? and event in ('Issue Suspensions','Name/Symbol Changes','Security Additions')""",
              [str(path),days[0],days[-1]]).fetchall():events[t].add(k)
    items=rows(OUT/'行情输入.csv')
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



def audit(td):
    task_check()
    check(sha(REPORT)=='cd9219672c0b1a0040bd9263abda55fdd75a2ecd2f3575cfc88566b0709b96df','R3')
    info=read(REPORT)
    check(info['code']==sha(PRODUCER) and info['schema']=='research_trial_v32' and not info['formal'] and
        info['grade']=='C' and not info['returns_read'],'scope')
    for n,h in info['programs'].items():check(sha(CODE.with_name(n+'.py'))==h,n)
    for p,h in info['pins'].items():check(sha(Path(p))==h,p)
    for name,h in info['files'].items():check(sha(OUT/name)==h,name)
    pins={}
    _,doc,files,_=frame('short',pins)
    snap=read(SNAP)
    pages=read(CAPTURE)['pages']
    prev=read(SRC/'收件.json')['pages']
    days=doc['days']
    check(days==snap['meta']['signal_days'] and days[-1]==info['signal'] and len(days)==11,'calendar')
    cut=clock(info['cutoff'])
    for key,row in pages.items():
        t=clock(row['received'])
        check(sha(Path(row['path']))==row['sha256'] and clock(prev[key]['received'])<t<=cut and t<=datetime.now(timezone.utc),'time')
        if key in days:
            check(all(r['date']==key and key<=r['lastupdated']<=t.date().isoformat() for r in rows(Path(row['path']))),'as-of '+key)
    union=rows(OUT/'联合清单.csv')
    check(len(union)==5599 and all(all(r[k]==(','.join(v) if isinstance(v,list) else v or '') for k,v in x.items())
        for x,r in zip(snap['rows'],union,strict=True)),'raw union')
    pool={r['symbol']:r for r in snap['rows'] if r['decision']=='ELIGIBLE_OBSERVED'}
    limits={x['永久ID'] for x in rows(REG.parent/'全池登记线索.csv') if x['信号日']==info['signal'] and x['此前46只封面另核'] not in ('','普通股标题')}
    with connect() as db:
        prevfiles={d+'.csv':Path(prev[d]['path']) for d in days}
        changed=compare(db,prevfiles,pages,days)
        roc,missing=independent_roc(db,days,pages,pool)
        risk,error,depth=check_risk(db,pages,doc,files,pool,pins)
    clean={s:v for s,v in roc.items() if s not in limits}
    check(len(clean)==2492 and len(missing)==121 and len(limits)==23 and len(pool)==2636,'sample')
    check(sum(days[-1] in x['missing'] for x in pool.values())==46,'gaps')
    leaders=rows(OUT/'两榜逐席.csv')
    changes=[['代码','永久ID','二次ROC10%','三次ROC10%','追涨原名次','追涨新名次','反转原名次','反转新名次']]
    stats={}
    body=''
    by_id={}
    for key,sgn in zip(KEYS[3:],(1,-1),strict=True):
        points=scores({s:sgn*v for s,v in clean.items()})
        ids=sorted(clean,key=lambda k:(-sgn*clean[k],k))
        table=rows(OUT/(key+'.csv'))
        by_id[key]={r['永久ID']:r for r in table}
        before={r['永久ID']:r for r in rows(LATEST.parent/(key+'.csv'))}
        check(len(table)==len(before)==len(by_id[key])==len(pool) and set(before)==set(roc)|set(missing),'all IDs')
        top=rows(OUT/(key+'-Top20.csv'))
        check(table[:20]==top==[{k:v for k,v in r.items() if k!='榜单'} for r in leaders if r['榜单']==LABELS[key]],'top')
        check(ids==[r['永久ID'] for r in table if r['名次']] and ids[:20]==list(before)[:20],'leaders')
        moved=risk_update=0
        dirty=[]
        for j,r in enumerate(table,1):
            s=r['永久ID'];t=r['代码']
            prior=before[s]
            check(pool[t]['security_id']==s and prior['证券名称']==r['证券名称'] and r['交易所状态']==pool[t]['financial_status'] and
               r['信号日']==days[-1] and clock(r['截止时间'])==cut and r['目录时间']==pages['nasdaq']['created'] and
               r['全部收件截至UTC']==max(x['received'] for x in pages.values()) and r['末日行情收件UTC']==pages[days[-1]]['received'],'source')
            if s in clean:
                check(int(r['名次'])==j and abs(F(r['百分位得分'])-F(points[s],len(clean)))<F(1,10**8),'rank')
            else:
                check(not r['名次'] and not r['百分位得分'] and r['入榜依据或未评分原因'] and
                   (s in limits and r['类别依据'] or s in missing and r['入榜依据或未评分原因']==missing[s]),'excluded '+t)
            if s in roc:
                check(abs(F(r['ROC10%'])-roc[s])<F(1,10**8),'ROC '+s)
            else:check(not r['ROC10%'],'missing')
            check(prior['名次']==r['二次名次'] and prior['ROC10%']==r['二次ROC10%'],'prior')
            if prior['ROC10%'].lstrip("'")!=r['ROC10%'].lstrip("'"):dirty.append(t)
            moved+=int(prior['名次']!=r['名次'])
            if prior['NATR14%']:
                check(t in risk and abs(float(r['NATR14%'])-risk[t])<1e-8,'risk')
                risk_update+=int(abs(float(prior['NATR14%'])-risk[t])>1e-10)
            else:check(not r['NATR14%'] and r['风险核验']==prior['风险核验'],'null')
        check(moved==info['board'][key]['moved'] and sorted(dirty)==info['dirty'] and risk_update==info['risk_changes'],'impact')
        stats[key]=[len(table),len(clean),moved,risk_update]
        body+='<section id="'+key+'"><small>2026-12-15　/　评分 2,492　/　初筛 2,636</small><h2>'+escape(LABELS[key])+'</h2><p>'+escape(METHOD[key])+'</p>'
        body+='<div class="links"><a href="../'+key+'-Top20.csv">前 20</a><a href="../'+key+'.csv">全榜及未评分原因</a></div>'
        body+='<div class="scroll"><table><thead><tr>'+''.join('<th>'+s+'</th>' for s in '名次 代码 证券名称 百分位 ROC10% NATR14% 交易所标记 风险核验'.split())+'</tr></thead><tbody>'
        for r in top:
            def fmt(v):return f'{float(v):.3f}' if v else '未知'
            parts=[r['名次'],r['代码'],r['证券名称'],fmt(r['百分位得分']),fmt(r['ROC10%']),fmt(r['NATR14%']),r['交易所状态'],r['风险核验']]
            body+='<tr>'+''.join('<td>'+escape(v)+'</td>' for v in parts)+'</tr>'
        body+='</tbody></table></div></section>'
    for s,x in by_id[KEYS[3]].items():
        y=by_id[KEYS[4]][s]
        check(x['ROC10%']==y['ROC10%'] and x['NATR14%']==y['NATR14%'],'shared')
        if x['代码'] in info['dirty']:
            changes.append([x['代码'],s,x['二次ROC10%'].lstrip("'"),x['ROC10%'],x['二次名次'],x['名次'],y['二次名次'],y['名次']])
    csvfile(td/'关键修订.csv',changes)
    prevlink=escape(os.path.relpath(LATEST.parent/'五榜与风险.html',DEST))
    change_html=''.join('<tr>'+''.join('<td>'+escape(r[i])+'</td>' for i in [0,2,3,4,5,6,7])+'</tr>' for r in changes)
    page=f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>短线双榜 · 2026-12-15 · 第三次收件</title><style>{CSS}</style><main>
    <header><small>NASDAQ　/　V3.2.1　/　C 级研究试排</small><h1>短线双榜　2026-12-15</h1>
    <p>行情信号日为 12 月 15 日。12 月 16 日 12:24:46 UTC 完成第三次收件，早于 21:00:01 UTC 截止。仅限研究。</p>
    <nav><a href="#roc10_trend">追涨</a><a href="#roc10_reversal">反转</a><a href="{prevlink}">长线 11 月末与短线旧版</a></nav></header>
    <section><h2>本次修订</h2><p>3 只股票收盘价修订。两榜各有 490 只股票名次变化，前 20 名成员和顺序均未改变。174 只股票的波动提示数值有变化，风险不参与排序。</p>
    <div class="scroll"><table>{change_html}</table></div>
    <p class="tag">初筛 2,636 只，144 只未评分，其中 46 只缺信号日行情。目录生成于纽约时间 12 月 16 日 07:01，晚于信号日。NATR 未核实显示未知。交易所 D、E 等提示与研究等级分开。</p>
    <div class="links"><a href="关键修订.csv">关键修订</a><a href="../行情差异.csv">行情差异</a><a href="../联合清单.csv">联合清单</a><a href="../行情输入.csv">逐股输入</a><a href="../两榜逐席.csv">两榜逐席</a><a href="../三次收件试排.json">来源回执</a></div></section>
    {body}</main></html>"""
    (td/INDEX.name).write_text(page,encoding='utf-8')
    parsed=TestLinks()
    parsed.feed(page)
    check(parsed.count==46 and len(parsed.links)==13,'render')
    for link in parsed.links:
        if link.startswith('#'):check(link[1:] in parsed.ids,'anchor')
        else:check((td/link).resolve().is_file() if not link.startswith('..') else (DEST/link).resolve().is_file(),'link '+link)
    return dict(source=sha(REPORT),code=sha(CODE),pins=pins,days=depth,scored=len(clean),missing=len(missing),holds=len(limits),
        stats=stats,changed=changed,risk_calculated=len(risk),error=error,grade='C',returns_read=False,formal=False,
        files={p.name:sha(p) for p in td.iterdir()})
if __name__=='__main__':
    guard(DEST,4<<30)
    start=perf_counter()
    with external_output_lock(M/'V3.2.lock'),TemporaryDirectory(dir=OUT) as tmp:
        td=Path(tmp)
        proof=audit(td)
        write(td/VERIFY.name,proof)
        if not DEST.exists():td.rename(DEST)
        check(read(VERIFY)==proof and all(sha(DEST/n)==h for n,h in proof['files'].items()),'verify')
        record('07T.short',VERIFY)
        print(VERIFY,sha(VERIFY),proof['stats'],proof['changed'],proof['days'],proof['error'],round(perf_counter()-start,3))

