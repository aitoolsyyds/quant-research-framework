"""Third capture risk lineage only. Never restart a missing Wilder state."""
from collections import Counter
import csv,gzip,math
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from center import M,guard,check,sha,write,read,external_output_lock
from trial_risk_v32 import frame,CAL,SEED,VERSION,sources,series,calc,eligibility
from third_trial_v321 import REPORT as R3, OUT as BOARD, SNAP3,CAPTURE,DAY
from verify_third_trial_v321 import VERIFY
from normalize import connect
from trial_v32 import task_check,record,csvfile,bind
from verify_trial_v32 import rows

CODE=Path(__file__).resolve()
OUT=BOARD/('风险溯源-'+sha(CODE)[:12])
REPORT=OUT/'风险溯源.json'

def inputs(pins):
    task_check()
    for p,h in [(R3,'cd9219672c0b1a0040bd9263abda55fdd75a2ecd2f3575cfc88566b0709b96df'),
                (VERIFY,'5f0b84b54d90c6cb7afded9a55ceeb72086faa8062a0025acceea0729110967d')]:
        bind(p,h,pins)
        src=read(p)
        for k,v in src['pins'].items():bind(Path(k),v,pins)
        for k,v in src['files'].items():bind(p.parent/k,v,pins)
    raw=read(R3)
    check(raw['grade']=='C' and not raw['formal'] and not raw['returns_read'] and raw['signal']==DAY,'trial')
    for n,h in raw['programs'].items():check(sha(CODE.with_name(n+'.py'))==h,n)
    bind(CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14',pins)
    with gzip.open(CAL,'rt') as f:
        days=[r['session_date'] for r in csv.DictReader(f) if SEED<=r['session_date']<=DAY]
    check(len(days)==2251 and sorted(set(days))==days and days[0]==SEED and days[-1]==DAY,'calendar')
    pool={r['symbol']:r for r in read(SNAP3)['rows'] if r['decision']=='ELIGIBLE_OBSERVED'}
    a,b=[{r['代码']:r for r in rows(BOARD/('roc10_'+k+'.csv'))} for k in ('trend','reversal')]
    check(len(a)==2636 and pool.keys()==a.keys()==b.keys(),'universe')
    for t,r in a.items():
        check(all(r[k]==b[t][k] for k in ('永久ID','NATR14%','风险核验')) and pool[t]['security_id']==r['永久ID'],'key')
    return days,pool,a

def audit(db,pins,td):
    days,pool,a=inputs(pins)
    _,doc,files,_=frame('short',pins)
    old,_,prior=sources(db,'short',doc,files,pins,days)
    pages=read(CAPTURE)['pages']
    recent=[pages[d]['path'] for d in days[-11:]]
    for k in ('tickers','actions'):files[k+'.zip']=Path(pages[k]['path'])
    blocked,splits=eligibility(db,'short',doc,files,pool,prior,pins,old,recent)
    seats=rows(BOARD/'两榜逐席.csv')
    leaders={r['代码']:r for r in seats}
    check(len(leaders)==40,'seat')
    table=['代码 永久ID 首条行情登记日 本段首日 固定首日有收盘 原风险状态 近15日行数 近15日高低收齐 近15日零量日数 近15日拆股记录数 近15日字段问题 NATR14% 末日收盘 ATR美元 最后14次贡献百分点 此前贡献百分点 单日最大贡献日期 最大贡献百分点'.split()]
    data={}
    changes=['代码 日期 前收 高 低 收 成交量 更新时间 真实波幅美元 对末日波动贡献百分点'.split()]
    for t,g in groupby(series(db,old,recent,pool.keys()),lambda r:r[0]):
        bars=list(g)
        check(t not in data,'ticker')
        r=a[t]
        tail=[z for z in bars if z[1]>=days[-15]]
        errors=[]
        if [z[1] for z in tail]!=days[-15:]:errors.append('缺日或重复')
        if any(not all(x is not None and math.isfinite(x) for x in z[2:6]) or not (0<z[3]<=z[4]<=z[2]) or z[5]<0 for z in tail):
            errors.append('价格或量异常')
        if any(not z[6] or z[6]>('2026-12-12' if z[1]<'2026-12-01' else '2026-12-16') for z in tail):errors.append('更新时间异常')
        base=bars[0][1]==SEED and bool(bars[0][4] and bars[0][4]>0)
        first=pool[t]['vendor_first_price_date']
        detail=[None]*6
        if r['NATR14%']:
            check(base and not blocked[t] and not errors,'invalid numeric '+t)
            status,day,pct,atr,_=calc(bars,days,doc['cutoff'][:10],splits[t])
            check(day==DAY and abs(pct-float(r['NATR14%']))<1e-8,'price path')
            close=bars[-1][4]
            daily=[]
            for i in range(1,len(days)):
                _,d,h,l,c,v,stamp,_=bars[i]
                prev=bars[i-1][4]
                tr=max(h,prev)-min(l,prev)
                contribution=100*tr/(14*close)*(13/14)**(len(days)-1-max(14,i))
                daily.append((contribution,d))
                if t in leaders and i>=len(days)-60:changes.append([t,d,prev,h,l,c,v,stamp,tr,contribution])
            total=math.fsum(z[0] for z in daily)
            check(abs(total-pct)<1e-8,'breakdown')
            peak,when=max(daily)
            detail=[close,atr,math.fsum(z[0] for z in daily[-14:]),math.fsum(z[0] for z in daily[:-14]),when,peak]
        data[t]=[t,r['永久ID'],first,bars[0][1],int(base),r['风险核验'],len(tail),int(not errors),
                 sum(z[5]==0 for z in tail),sum(days[-15]<=d<=DAY for d in splits[t]),'，'.join(errors),r['NATR14%'],*detail]
    check(data.keys()==a.keys(),'coverage')
    csvfile(td/'全池风险依据.csv',table+[data[t] for t in sorted(data)])
    csvfile(td/'前40席.csv',[['榜单','名次',*table[0]]]+[[r['榜单'],r['名次'],*data[r['代码']]] for r in seats])
    csvfile(td/'原值分解.csv',changes)
    def count(group):
        c=Counter()
        for t in group:
            z=data[t]
            c.update(['pool'])
            if z[7]:c['recent_complete']+=1
            if z[11]:
                c['numeric']+=1
                if z[5]!='仅快照诊断':c['venue_pending']+=1
                if float(z[11])>100:c['above100']+=1
            if '缺起算日' in z[5]:
                c['seed_flag']+=1
                if z[4]:c['unexpected_bar']+=1
                if z[2]>SEED:c['later_first']+=1
                if z[7]:c['complete_but_seed_flag']+=1
                if z[5]=='缺起算日行情':c['only_seed_flag']+=1
        return dict(c)
    return dict(signal=DAY,version=VERSION,seed=SEED,days=len(days),grade='C',formal=False,returns_read=False,
       pool=count(pool),seats=count(leaders),pins=pins,code=sha(CODE),files={p.name:sha(p) for p in td.iterdir()},
       notes='近15日只核字段，不代表身份连续、成交或复权正确。拆股数仅计旧段可核记录，接缝疑点保留。仅分解原有快照，不补算、换种子或改名次。')

if __name__=='__main__':
    guard(OUT,4<<30)
    t0=perf_counter()
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=BOARD) as tmp:
        td=Path(tmp)
        proof=audit(db,{},td)
        write(td/REPORT.name,proof)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/n)==v for n,v in proof['files'].items()),'readback')
        record('03',REPORT)
        print(REPORT,sha(REPORT),proof['pool'],proof['seats'],round(perf_counter()-t0,2))
