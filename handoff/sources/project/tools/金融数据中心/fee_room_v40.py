"""Isolate historical Section 31 sensitivity from all-in scenarios. Do not infer account fees."""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv,math
from collections import defaultdict
from datetime import date,timedelta
from statistics import fmean
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,METHODS
from gp_exchange_v40 import OUT as E,X
from delay_report_v40 import Y,COMP,OUT as A
from drift_v40 import OUT as B
CODE=Path(__file__).resolve()
OUT=X/('历史卖出费与承受空间-'+sha(CODE)[:12])
NOTE='独立费用情景。以 SEC 第31条公开费率为参照，不代表账户实际收费。按统一资金、等权目标变化计单边金额。原有全包费用不再重复加计本项。'
RATES=[
('2015-01-01',22.10,'news/pressrelease/2015-8.html'),
('2015-02-14',18.40,'news/pressrelease/2015-8.html'),
('2016-02-16',21.80,'news/pressrelease/2016-2.html'),
('2017-07-04',23.10,'newsroom/press-releases/2017-111'),
('2018-05-22',13.00,'newsroom/press-releases/2018-67'),
('2019-04-16',20.70,'newsroom/press-releases/2019-30'),
('2020-02-18',22.10,'newsroom/press-releases/2020-7')]
def rate(day):
    check('2015-01-01'<=day<='2020-12-31','range')
    return max(x for x in RATES if x[0]<=day)[1]
def span(day):
    # Window sensitivity only. No trading calendar or price from the following year.
    stop=min(date(2020,12,31),date.fromisoformat(day)+timedelta(days=7)).isoformat()
    v=[rate(day)]+[r for d,r,_ in RATES if day<d<=stop]
    return min(v),max(v)
def rows(p):
    with p.open() as f:return list(csv.DictReader(f))
def save(p,rs):
    with p.open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=rs[0].keys())
        w.writeheader()
        w.writerows(rs)
def run(db,td):
    pins={}
    for root,h,names in [
        (E,'c040f1c9a3eeed09119f3393d621d21757f9bcd8ceca8a72039f33869a36264d',['入选28项.csv','剩余132项.csv']),
        (A,'2b37e3e387d77a6364a6cc665ff8863654acddd9e9c740f32d9097eba2a879d4',['同日三时点.csv']),
        (B,'4649fb7d189296cca42acebb56d6314880a4aa0d08159a33b55ac79cc9e3519f',['逐期权重漂移.csv']),
        (Y,'825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784',['延迟时钟.csv']),
        (COMP,'5f8f9d702d119e6b9c67049f0ac19d2d2401af11b2cd88a89eee116a443cfd17',['逐期延迟贡献.csv'])]:
        path=root/'复验.json'
        check(sha(path)==h and read(path)['formal'] is False,path)
        pins[str(path)]=h
        for n in names:
            pins[str(root/n)]=read(path)['files'][n]
            check(sha(root/n)==pins[str(root/n)],n)
    save(td/'卖出费率.csv',[dict(from_in_scope=d,usd_per_million=r,source='https://www.sec.gov/'+u) for d,r,u in RATES])
    times={(r['lane'],r['d']):r for r in rows(Y/'延迟时钟.csv')}
    check(len(times)==1578 and sum(not d['end2'] for d in times.values())==1,'dates')
    led=[]
    for shift,source in [(0,B/'逐期权重漂移.csv'),(1,COMP/'逐期延迟贡献.csv')]:
        for r in rows(source):
            method=r['method']
            lane='long' if method in ('cg','eq','cm') else 'short'
            t=times[lane,r['d']]
            seq=int(r['seq2' if shift else 'seq'])
            total=int(r['total2' if shift else 'total'])
            en,ex=(t['start2'],t['end2']) if shift else (t['en'],t['ex'])
            check(r['d']<en<ex<='2020-12-31' and total==(70 if lane=='long' else 1508-shift),'clock')
            first,last=int(seq==1),int(seq==total)
            r0,r1=span(en)
            f0,f1=span(ex)
            for cap in ['stress','open']:
                one=dict(method=method,scope=r['scope'],shift=shift,cap=cap,d=r['d'],en=en,ex=ex,
                   seq=seq,total=total,gross_pp=100*float(r['delayed' if shift else 'gross']),
                   ppm_trade=rate(en),ppm_lo=r0,ppm_hi=r1,ppm_exit=rate(ex))
                for side,prefix in [('top','s'),('pool','b')]:
                    for bound in ['lo','hi']:
                        k=prefix+'_'+bound+('_open' if cap=='open' else '') if shift else side+'_'+cap+'_'+bound
                        turnover=float(r[k])
                        rebal=(turnover-first-last)/2
                        check(-1e-10<=rebal<=1.0000000001,'weights')
                        dollars=rebal+last
                        check(abs((first+rebal)+dollars-turnover)<1e-10,'self finance')
                        one[side+'_turn_'+bound]=turnover
                        one[side+'_sell_'+bound]=dollars
                        one[side+'_trade_fee_'+bound]=(rebal*rate(en)+last*rate(ex))/1e4
                        one[side+'_fee_'+bound]=(rebal*(r0 if bound=='lo' else r1)+last*(f0 if bound=='lo' else f1))/1e4
                led.append(one)
    check(len(led)==25800 and len({(r['method'],r['scope'],r['shift'],r['cap'],r['d']) for r in led})==25800,'periods')
    save(td/'逐期卖出拆分.csv',led)
    groups=defaultdict(list)
    for r in led:
        for seg in ['all',r['d'][:4],'first' if r['seq']*2<=r['total'] else 'last']:
            groups[r['method'],r['scope'],r['shift'],r['cap'],seg].append(r)
    out=[]
    ref={(r['method'],r['scope']):r for r in rows(A/'同日三时点.csv') if r['bps']=='50'}
    for (m,s,t,c,segment),data in sorted(groups.items()):
        mean=lambda name:fmean(z[name] for z in data)
        if segment=='all':
            check([r['seq'] for r in data]==list(range(1,len(data)+1)) and
                  all(b['en']==a['ex'] for a,b in zip(data,data[1:])),'rebalance')
            for side in ['top','pool']:
                for b in ['lo','hi']:
                    check(abs(mean(side+'_turn_'+b)/2-mean(side+'_sell_'+b))<1e-10,'total')
        gross=mean('gross_pp')
        for baseline in ['both','free_pool']:
            row=dict(method=m,scope=s,shift=t,cap=c,segment=segment,baseline=baseline,n=len(data),gross_pp=gross)
            for b,h in [('lo','hi'),('hi','lo')]:
                pool=lambda name:mean('pool_'+name+'_'+b) if baseline=='both' else 0.
                diff=mean('top_turn_'+h)-pool('turn')
                fee=mean('top_fee_'+h)-pool('fee')
                net=gross-fee
                row['turn_diff_'+b]=diff
                row['top_fee_'+b]=mean('top_fee_'+b)
                row['pool_fee_'+b]=mean('pool_fee_'+b)
                row['net_reg_'+b]=net
                row['net_trade_date_'+b]=gross-mean('top_trade_fee_'+h)+pool('trade_fee')
                row['allin50_'+b]=gross-.5*diff
                row['other25_'+b]=net-.25*diff
                row['double_other25_'+b]=gross-2*fee-.50*diff
                row['remaining_bps_'+b]=100*net/diff if net>0 and diff>0 else None
                row['room_type_'+b]='POSITIVE_LIMIT' if net>0 and diff>0 else ('NO_START_MARGIN' if net<=0 else 'NONPOSITIVE_TURN_DIFF')
                if t and segment=='all' and c=='stress' and baseline=='both':
                    check(abs(row['allin50_'+b]-float(ref[m,s]['delay_'+b]))<1e-9,'bridge')
            for k in ['net_reg','net_trade_date','allin50','other25','double_other25']:
                check(row[k+'_lo']<=row[k+'_hi']+1e-10,k)
            out.append(row)
    check(len(out)==720,'summary')
    save(td/'五榜剩余费用空间.csv',out)
    return pins,dict(period_pairs=len(led)//2,rows=len(out),official_rate_intervals=len(RATES),
                     assumption='卖出额全额按公开费率折算，交易日口径另列，另测其后七个日历日内费率变更边界。首行日期为研究起点。')
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

