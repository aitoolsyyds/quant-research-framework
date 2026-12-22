"""07T. R3 actual pre-cutoff receipt. Rebuild the affected cross sections; no return or publication interface."""
from delta_watch_v321 import (M,guard,read,sha,check,write,Path,clock,task_check,bind,record,csvfile,connect,
    external_output_lock,TemporaryDirectory,TARGET,SRC,SNAP,SEED,LATEST,SECOND,REG,KEYS,LABELS,display,
    rows,frame,data,same,bound,apply,risk_step,changes_for,archive_changes)
from trial_v32 import TRIAL
from collections import Counter,defaultdict
from time import perf_counter
from fractions import Fraction
from html import escape
from datetime import datetime,timezone
import json,os
CODE=Path(__file__).resolve()
SRC3=M/'20261216-watch-r3'
SNAP3=SRC3/'初筛-c6e59a0f2586.json'
OUT=TARGET/('短线三次收件-'+sha(CODE)[:12])
REPORT=OUT/'三次收件试排.json'
CAPTURE=SRC3/'收件.json'
DAY='2026-12-15'
def prepare(pins):
    task_check()
    bound(LATEST,'f15477c7f017fe1fc41af088abf215c8da4a73153bbcf491ae79cedb92b23732',pins)
    bound(SECOND,'3ba29298d3ef4866cdcc3b3a806ad56a146611782da9f305e6420e4dcc5a928d',pins)
    bind(LATEST.parent/'独立复核-0d2b997b2d06.json','c98a3691e1d0b2c8fe67d7fae76844af3ce102ff8229c5e2de65338388677520',pins)
    bind(REG,'20465cae8f22181b64020e7740b5497a436e0ce6b32a138f659b027e4c846122',pins)
    bind(REG.parent/'全池登记线索.csv',read(REG)['files']['全池登记线索.csv'],pins)
    for p,h in [(SEED,'efed44a2c05f354da955f6db271a474aa30d6be1b1e6cc2632074c825ada6fea'),
       (SRC/'收件.json','d755fc85cf382b0c029d526382335aa362f1bed3f854ed24c5e4ac8d07f2de27'),
       (SNAP,'802ba369b32c06f6ccd30b9a138b0f1585451ef230324b5b13602646c87677ab'),
       (CAPTURE,'430c8072742f5b58420cc5879109a2cebbc0d876a3bf99907398ae8aa603030e'),
       (SRC3/'日末补件.json','c876d7d893092c370882a091dd13c6b9761788ebbfae3afde12a3cd2858b80c6'),
       (SNAP3,'a0274860db1215e1ec6b63c64fe4076ca1280657143c9b04ab21c7bc25742201')]:bind(p,h,pins)
    for path,key in [(CAPTURE,'close_dependencies_v321'),(SNAP3,'pool_close_v321'),(SRC3/'日末补件.json','capture_close_v321')]:
        check(sha(CODE.with_name(key+'.py'))==read(path).get('program',read(path).get('code')),'code')
    old,new=read(SNAP),read(SNAP3)
    m=new['meta']
    check(m['clock']==old['meta']['clock'] and m['signal_days']==old['meta']['signal_days'] and m['signal_days'][-1]==DAY,'window')
    check(len(old['rows'])==len(new['rows'])==5599,'union')
    def membership(rs):
        fields='symbol security_id directory_name financial_status decision vendor_category vendor_exchange vendor_delisted vendor_first_price_date'.split()
        return sorted(tuple(r[k] for k in fields) for r in rs)
    check(membership(old['rows'])==membership(new['rows']),'identity')
    pool={r['symbol']:r for r in new['rows'] if r['decision']=='ELIGIBLE_OBSERVED'}
    prior={r['symbol']:r for r in old['rows'] if r['decision']=='ELIGIBLE_OBSERVED'}
    check(len(pool)==2636 and all(pool[t]['actions']==r['actions'] for t,r in prior.items()),'events')
    with connect() as db:
        _,_,base,_,events,_=data('short',db,pins)
        check(all(base[t]['actions']==r['actions'] and base[t]['security_id']==r['security_id'] for t,r in pool.items()),'original')
    pages=[read(z)['pages'] for z in [SRC/'收件.json',CAPTURE]]
    check(set(pages[0])==set(pages[1])==set(m['signal_days'])|{'nasdaq','tickers','actions'},'inputs')
    for key in pages[0]:
        v,w=[z[key] for z in pages]
        check(v['sha256']==w['original'] and clock(v['received'])<clock(w['received'])<=clock(m['clock']),'receipt order')
        for r in [v,w]:
            bind(Path(r['path']),r['sha256'],pins)
            bind(Path(r['receipt']),r['receipt_sha'],pins)
            d=read(Path(r['receipt']))
            check(d['sha256']==r['sha256'] and d.get('received',d.get('fetched'))==r['received'] and r['in_time'],'binding')
    check(clock(m['directory'])<=clock(m['received']['nasdaq']) and all(m['received'][k]==v['received'] for k,v in pages[1].items()),'directory')
    return old,new,prior,pool,pages,events
def compare(pages,days,pool):
    diff=[['日期','代码','池内','变动字段','原值','新值']]
    counts={}
    quotes=[defaultdict(dict),defaultdict(dict)]
    for day in days:
        values=[]
        for j,p in enumerate(pages):
            d={}
            for row in rows(Path(p[day]['path'])):
                t=row['ticker']
                check(row['date']==day and t not in d,'duplicate')
                d[t]=row
                if t in pool:
                    quotes[j][t][day]=tuple(row[k] or None for k in ['close','volume','lastupdated','low','high','close'])
            check(len(d)==p[day]['rows'],'length')
            values.append(d)
        stats=Counter()
        for t in sorted(values[0].keys()|values[1].keys()):
            a,b=[d.get(t,{}) for d in values]
            if a==b:continue
            fields=sorted(k for k in a.keys()|b.keys() if a.get(k)!=b.get(k))
            stats['changed']+=1
            if t in pool:
                stats['pool']+=1
                stats.update(fields)
            diff.append([day,t,t in pool,','.join(fields),*[json.dumps({k:r.get(k) for k in fields},sort_keys=True) for r in (a,b)]])
        counts[day]=dict(stats)
    return quotes,diff,counts

def run(td):
    pins={}
    old,new,before,pool,pages,events=prepare(pins)
    m=new['meta']
    days=m['signal_days']
    union=new['rows']
    cols=list(dict.fromkeys(k for r in union for k in r))
    csvfile(td/'联合清单.csv',[cols]+[[','.join(r[k]) if isinstance(r.get(k),list) else r.get(k,'') for k in cols] for r in union])
    changes=archive_changes({k+'.zip':Path(pages[0][k]['path']) for k in ('tickers','actions')},pages[1],pool)
    csvfile(td/'主档与事件差异.csv',changes)
    quotes,diff,stats=compare(pages,days,pool)
    csvfile(td/'行情差异.csv',diff)
    limits=changes_for('short',DAY)
    full=(m,pool,quotes[1],events,{})
    start=apply('short',(old['meta'],before,quotes[0],events,{}),limits)
    same(start,LATEST.parent)
    changed=apply('short',full,limits,start)
    direct=apply('short',full,limits)
    repeated=apply('short',full,limits,changed)
    check(all(changed[k]==direct[k]==repeated[k] for k in ['raw','boards','eligible','cache']) and not repeated['dirty']
       and not repeated['rebuilt'] and changed['rebuilt']==[3,4],'repeat')
    risk_seed=read(SEED)['risk']
    risks={}
    audit=['永久ID 代码 原快照风险 新快照风险 重算起点'.split()]
    for t,s in sorted(risk_seed.items()):
        r=risk_step(s,days,quotes[0][t],m['clock'][:10])
        stepped=risk_step(s,days,quotes[1][t],m['clock'][:10],r)
        all_days=risk_step(s,days,quotes[1][t],m['clock'][:10])
        check(r and stepped and stepped['states']==all_days['states'],'Wilder steps')
        risks[t]=stepped['value']
        audit.append([pool[t]['security_id'],t,r['value'],risks[t],stepped['first']])
    csvfile(td/'波动递推.csv',audit)
    csvfile(td/'行情输入.csv',[['永久ID','代码',*days,'事件','缺失','异常']]+[[pool[t]['security_id'],t,
        *[quotes[1][t].get(d,[''])[0] for d in days],','.join(sorted(events.get(t,[]))),','.join(pool[t]['missing']),','.join(pool[t]['flagged'])] for t in sorted(pool)])
    info={}
    lead=[]
    rdelta={}
    for i in (3,4):
        k=KEYS[i]
        board=changed['boards'][i]
        table=rows(LATEST.parent/(k+'.csv'))
        cols='名次 代码 证券名称 百分位得分 ROC10% 入榜依据或未评分原因 永久ID 信号日 目录时间 末日行情收件UTC 全部收件截至UTC 截止时间 状态 交易所状态 NATR14% 风险观察日 风险核验 类别复核 类别依据 二次名次 二次ROC10% 评分数 初筛数 数据来源'.split()
        body=[]
        moved=0
        for r in table:
            t=r['代码']
            sid=r['永久ID']
            check(pool[t]['security_id']==sid and ((sid in limits)==bool(r['类别依据'])),'mask')
            pos,score=board.get(sid,(None,None))
            price=changed['raw'][sid][0]
            if pos:
                note=('10 个交易日涨幅排名靠前' if i==3 else '10 个交易日涨幅排名靠后，按反向百分位展示') if pos<=20 else '得分未进入前20'
            else:
                check(not r['名次'] and changed['raw'][sid]==start['raw'][sid],'new gap')
                note=r['入榜依据或未评分原因']
            if str(pos or '')!=r['名次']:moved+=1
            risk=None
            if r['NATR14%']:
                risk=risks[t]
                if abs(float(r['NATR14%'])-risk)>1e-10:rdelta[t]=risk
            body.append([pos,t,r['证券名称'],display(score),display(price),note,sid,DAY,m['directory'],m['received'][DAY],max(m['received'].values()),m['clock'],
                '截止前三次试排 C',pool[t]['financial_status'],risk,DAY,r['风险核验'],r['类别复核'],r['类别依据'],r['名次'],r['ROC10%'],len(board),len(pool),str(CAPTURE)])
        body.sort(key=lambda z:(z[0] or 100000,z[6]))
        csvfile(td/(k+'.csv'),[cols]+body)
        csvfile(td/(k+'-Top20.csv'),[cols]+body[:20])
        check([z[6] for z in body[:20]]==[r['永久ID'] for r in table[:20]],'new leader review')
        lead.extend([[LABELS[k],*z] for z in body[:20]])
        info[k]=dict(moved=moved,scored=len(board),unscored=len(body)-len(board),top_changed=0,
          risk=sum(z[14] is not None for z in body[:20]),known=sum(z[14] is not None for z in body))
    csvfile(td/'两榜逐席.csv',[['榜单',*cols]]+lead)
    return dict(schema=TRIAL,grade='C',version='20261216-watch-r3',signal=DAY,received=m['received'],directory=m['directory'],
        cutoff=m['clock'],pins=pins,code=sha(CODE),programs={n:sha(CODE.with_name(n+'.py')) for n in ('delta_engine_v321','delta_watch_v321','trial_v32',
        'trial_risk_v32','increment_trial_v32','research_v3','refresh_short_v321','capture_close_v321','pool_close_v321','close_dependencies_v321')},
        files={p.name:sha(p) for p in td.iterdir()},pool=len(pool),union=len(union),dirty=changed['dirty'],board=info,
        archive_changes=len(changes)-1,prices=stats,risk_changes=len(rdelta),recalculated=sum(bool(r[4]) for r in audit[1:]),risk_seed=len(risks),
        missing=sum(DAY in r['missing'] for r in pool.values()),formal=False,returns_read=False,
        notes='全量并列百分位重排，风险只展示沿革核对后允许的快照。不回写 R2。目录晚于观察日，截止未到，不视为正式全池、建议、交易或收益证明。')
if __name__=='__main__':
    guard(OUT,4<<30)
    t0=perf_counter()
    with external_output_lock(M/'V3.2.lock'),TemporaryDirectory(dir=TARGET) as tmp:
        td=Path(tmp)
        proof=run(td)
        write(td/REPORT.name,proof)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/n)==h for n,h in proof['files'].items()),'stored')
        record('07T.short',REPORT)
        print(REPORT,sha(REPORT),proof['board'],proof['dirty'],proof['risk_changes'],proof['recalculated'],round(perf_counter()-t0,3))

