"""Exercise actual R1 to R2 data and successive eligibility checks. Preserve all older 07T products."""
from pathlib import Path
from fractions import Fraction
from tempfile import TemporaryDirectory
from collections import Counter
from time import perf_counter
from datetime import datetime,timezone
import json,sys
from center import check,guard,read,write,sha,M,external_output_lock
from normalize import connect
from trial_v32 import TARGET,task_check,bind,csvfile,record,data,clock,LABELS,display
from trial_risk_v32 import frame
from verify_trial_v32 import rows
from watch_actions_dec16 import records
from second_trial_v321 import SRC,SNAP,REPORT as SECOND,SEED
from class_watch_v321 import REPORT as LATEST,PREV,REG,BRIDGE
from delta_engine_v321 import apply,risk_step,stamp

CODE=Path(__file__).resolve()
ENGINE=CODE.with_name('delta_engine_v321.py')
OUT=TARGET/('五榜增量核对-'+sha(CODE)[:8]+sha(ENGINE)[:8])
REPORT=OUT/'更新复核.json'
STATE=OUT/'首次检查点'
KEYS=list(LABELS)


def encode(v):
    if isinstance(v,Fraction):return {'f':str(v)}
    if isinstance(v,tuple):return {'t':list(map(encode,v))}
    if isinstance(v,list):return list(map(encode,v))
    if isinstance(v,dict):return {'m':[[k,encode(a)] for k,a in v.items()]}
    return v


def decode(v):
    if isinstance(v,list):return list(map(decode,v))
    if not isinstance(v,dict):return v
    if 'f' in v:return Fraction(v['f'])
    if 't' in v:return tuple(map(decode,v['t']))
    return {k:decode(a) for k,a in v['m']}


def bound(meta,h,pins):
    bind(meta,h,pins)
    doc=read(meta)
    check(not doc.get('formal') and not doc.get('returns_read'),'scope')
    for k,v in doc['files'].items():bind(meta.parent/k,v,pins)


def same(v,base):
    for i,board in v['boards'].items():
        table=rows(base/(KEYS[i]+'.csv'))
        check(len(table)==len(v['raw']) and set(v['raw'])=={r['永久ID'] for r in table},'identity')
        for r in table:
            s=r['永久ID']
            check((s in board)==bool(r['名次']),'inclusion '+r['代码'])
            if s in board:
                pos,score=board[s]
                check(str(pos)==r['名次'] and abs(display(score)-float(r['百分位得分']))<1e-8,'score '+s)


def baseline(db,pins,resume):
    result={}
    docs={}
    files={}
    for line in ['long','short']:
        folder,d,files[line],_=frame(line,pins)
        m,u,p,q,a,f=data(line,db,pins)
        if not resume:
            state=apply(line,(m,p,q,a,f),{})
            same(state,folder)
            result[line]=state
        docs[line]=(m,u,p,q,a,f)
    bind(SEED,'efed44a2c05f354da955f6db271a474aa30d6be1b1e6cc2632074c825ada6fea',pins)
    if resume:return None,docs,files
    seed=read(SEED)['risk']
    m,u,p,q,a,f=docs['short']
    result['risk']={t:risk_step(s,m['signal_days'],q[t],m['clock'][:10]) for t,s in seed.items()}
    check(all(result['risk'].values()),'seed')
    return result,docs,files


def persist(initial,pins):
    if not STATE.exists():
        with TemporaryDirectory(dir=OUT) as td:
            tmp=Path(td)/'checkpoint'
            tmp.mkdir()
            raw=tmp/'原状态.json'
            raw.write_text(json.dumps(encode(initial),ensure_ascii=False,separators=(',',':'),allow_nan=False))
            write(tmp/'索引.json',dict(pins=pins,digest=sha(raw),formal=False,returns_read=False))
            check(decode(read(raw))==initial,'codec')
            tmp.rename(STATE)
    return sha(STATE/'索引.json')


def restore(folder,digest,pins):
    p=folder/'索引.json'
    check(sha(p)==digest,'checkpoint identity')
    ref=read(p)
    check(ref['pins']==pins and all(sha(Path(k))==v for k,v in pins.items()),'source drift')
    raw=folder/'原状态.json'
    check(sha(raw)==ref['digest'],'checkpoint hash')
    return decode(read(raw))


def archive_changes(old,pages,pool):
    table=['源 操作 主键 生效日 字段 相关初筛代码 处理'.split()]
    def pair(k):
        return [records(p) for p in (old[k+'.zip'],Path(pages[k]['path']))]
    def keyed(it):
        seen={}
        for r in it:
            k=(r['table'],r['permaticker'],r['ticker'])
            check(k not in seen,'duplicate master')
            seen[k]=r
        return seen
    a,b=map(keyed,pair('tickers'))
    for k in sorted(a.keys()|b.keys()):
        t=k[2]
        inside=t in pool and k[0]=='stocks'
        if a.get(k)==b.get(k):continue
        if k in a and k in b:
            fields=[f for f in a[k] if a[k][f]!=b[k][f]]
            op='修改'
            effective=[f for f in fields if not (f in ['figi','cusips'] and
                        sorted(a[k][f].split())==sorted(b[k][f].split()))]
            if inside:check(set(effective)<={'lastupdated','lastpricedate','lastquarter'},'identity drift')
            status='顺序变化' if not effective else '财报跟踪' if 'lastquarter' in effective else '行情元数据' if inside else '池外待核'
        else:
            check(not inside,'membership changed')
            fields=['整行'];op='新增' if k in b else '删除';status='池外待核'
        table.append(['主档',op,'/'.join(k),'',','.join(fields),t if inside else '',status])
    a,b=[Counter((r['date'],r['action'],r['ticker'],r['name'],r['value'],r['contraticker'],r['contraname']) for r in it) for it in pair('actions')]
    for op,changed in [('删除',a-b),('新增',b-a)]:
        for d,kind,t,_,v,u,_ in sorted(changed.elements()):
            inside=sorted({t,u}&pool.keys())
            if inside:check(kind in ('relation','dividend'),'action requires new window')
            table.append(['公司行动',op,t+'/'+u,d,kind+('/'+v if v else ''),','.join(inside),
                    '晚于观察日' if d>'2026-12-15' else '仅关联信息' if kind=='relation' else '分红另核'])
    return table


def next_frame(old,files,pins):
    m,u,p,q,a,f=old
    bind(SRC/'收件.json','d755fc85cf382b0c029d526382335aa362f1bed3f854ed24c5e4ac8d07f2de27',pins)
    bind(SNAP,'802ba369b32c06f6ccd30b9a138b0f1585451ef230324b5b13602646c87677ab',pins)
    pages=read(SRC/'收件.json')['pages']
    fresh=read(SNAP)
    stamp(fresh['meta'])
    check(set(pages)==set(m['signal_days'])|{'nasdaq','tickers','actions'},'page coverage')
    cols='symbol security_id decision directory_name financial_status vendor_category vendor_exchange vendor_delisted vendor_first_price_date'.split()
    def key(rs):return sorted(tuple(r[k] for k in cols) for r in rs)
    check(key(u)==key(fresh['rows']),'membership changed')
    new={r['symbol']:r for r in fresh['rows'] if r['decision']=='ELIGIBLE_OBSERVED'}
    check(all(new[t]['actions']==p[t]['actions'] for t in p),'event revision')
    quotes={t:dict(r) for t,r in q.items()}
    days=[]
    for k,v in pages.items():
        bind(Path(v['path']),v['sha256'],pins)
        bind(Path(v['receipt']),v['receipt_sha'],pins)
        raw=read(Path(v['receipt']))
        original=files[{'tickers':'tickers.zip','actions':'actions.zip','nasdaq':'nasdaqlisted.txt'}.get(k,k+'.csv')]
        check(v['original']==sha(original) and raw['sha256']==v['sha256'],'file')
        check(clock(m['received']['directory' if k=='nasdaq' else k])<clock(v['received'])<=clock(m['clock'])
            and raw.get('received',raw.get('fetched'))==v['received']==fresh['meta']['received'][k],'late revision')
        if k not in m['signal_days'] or v['sha256']==v['original']:continue
        days.append(k)
        for t in quotes:quotes[t].pop(k,None)
        seen=set()
        for r in rows(Path(v['path'])):
            t=r['ticker']
            check(r['date']==k and t not in seen,'bar duplicate')
            seen.add(t)
            if t in new:quotes.setdefault(t,{})[k]=tuple(r[j] or None for j in ('close','volume','lastupdated','low','high','close'))
        check(len(seen)==v['rows'],'length')
    return (fresh['meta'],new,quotes,a,{}),sorted(days),archive_changes(files,pages,p)



def changes_for(line,signal):
    holds={r['永久ID']:('price','gp') for r in rows(REG.parent/'全池登记线索.csv')
           if r['信号日']==signal and r['此前46只封面另核'] not in ('','普通股标题')}
    check(len(holds)==23,'scope')
    if line=='long':
        for s in ['SHARADAR:640301','SHARADAR:644475']:holds[s]=('price',)
    return holds


def replay(start,frames,folders):
    detail=['频率 永久ID 代码 数值更新原因 评分限制 风险回算起点 风险变动'.split()]
    changes=['分支 永久ID 代码 初次名次 二次名次 复核后名次 初次百分位 二次百分位 复核后百分位'.split()]
    tally={}
    seed=read(SEED)['risk']
    risk_rows={r['代码']:r for r in rows(SECOND.parent/'波动变化.csv')}
    for line in ['short','long']:
        meta,pool,quotes,_,_=frames[line]
        before=start[line]
        limits=changes_for(line,'2026-12-15' if line=='short' else '2026-11-30')
        middle=apply(line,frames[line],{},before)
        last=apply(line,frames[line],limits,middle)
        check(not last['dirty'],'overlay should not recalculate raw factors')
        again=apply(line,frames[line],limits,last)
        check(not again['dirty'] and not again['rebuilt'] and again['boards']==last['boards'],'idempotence')
        direct=apply(line,frames[line],limits)
        check(all(direct[k]==last[k] for k in ['raw','boards','eligible','cache']),'full replay')
        same(middle,folders[line])
        same(last,LATEST.parent)
        count=Counter()
        positions={}
        for t,r in sorted(pool.items()):
            s=r['security_id']
            first=changed=''
            if line=='short' and t in seed:
                prev=start['risk'][t]
                risk=risk_step(seed[t],meta['signal_days'],quotes[t],meta['clock'][:10],prev)
                full=risk_step(seed[t],meta['signal_days'],quotes[t],meta['clock'][:10])
                check(risk and risk['states']==full['states'] and abs(risk['value']-float(risk_rows[t]['新NATR14%']))<1e-8,'risk '+t)
                first=risk['first'] or ''
                check(first==risk_rows[t]['递推起点'],'risk origin')
                changed=int(abs(prev['value']-risk['value'])>1e-10)
                count['changed']+=changed
                count['replayed']+=int(bool(first))
                count['bars']+=len(meta['signal_days'])-meta['signal_days'].index(first) if first else 0
                count['tested']+=1
            detail.append([line,s,t,','.join(middle['work'][s]),','.join(limits.get(s,())),first,changed])
            for i in last['boards']:
                seq=[v['boards'][i].get(s,(None,None)) for v in (before,middle,last)]
                changes.append([KEYS[i],s,t,*[v[0] for v in seq],*[display(v[1]) for v in seq]])
                totals=positions.setdefault(KEYS[i],[0,0,0])
                for j in range(2):totals[j]+=int(seq[j][0]!=seq[j+1][0])
                totals[2]+=int(seq[-1][0] is not None)
        tally[line]=dict(pool=len(pool),dirty=middle['dirty'],reused=len(pool)-len(middle['dirty']),
          input_rerank=middle['rebuilt'],class_rerank=last['rebuilt'],risk=dict(count),positions=positions)
    return detail,changes,tally


def run(token):
    task_check()
    guard(OUT,3<<30)
    OUT.mkdir(exist_ok=True)
    dependencies=['delta_engine_v321.py','trial_v32.py','increment_trial_v32.py','trial_risk_v32.py','watch_actions_dec16.py','research_v3.py']
    pins={str(k):sha(k) for k in [CODE,*[CODE.with_name(n) for n in dependencies]]}
    with connect() as db:
        state,docs,files=baseline(db,pins,bool(token))
    if not token:
        digest=persist(state,pins)
        check(restore(STATE,digest,pins)==state,'recovery')
        print(STATE,digest)
        return
    state=restore(STATE,token,pins)
    bind(STATE/'索引.json',token,pins)
    bind(STATE/'原状态.json',read(STATE/'索引.json')['digest'],pins)
    bound(SECOND,'3ba29298d3ef4866cdcc3b3a806ad56a146611782da9f305e6420e4dcc5a928d',pins)
    bound(LATEST,'f15477c7f017fe1fc41af088abf215c8da4a73153bbcf491ae79cedb92b23732',pins)
    bound(REG,'20465cae8f22181b64020e7740b5497a436e0ce6b32a138f659b027e4c846122',pins)
    bind(LATEST.parent/'独立复核-0d2b997b2d06.json','c98a3691e1d0b2c8fe67d7fae76844af3ce102ff8229c5e2de65338388677520',pins)
    bind(SECOND.parent/'独立核对-2868eb4386d9.json','3d3bc5b0682e5225027523e44126e164530bab6d07491681be09b53fcfe80cdf',pins)
    short,days,changes=next_frame(docs['short'],files['short'],pins)
    m,u,p,q,a,f=docs['long']
    frames=dict(long=(m,p,q,a,f),short=short)
    detail,orders,tally=replay(state,frames,dict(long=frame('long',pins)[0],short=SECOND.parent))
    tables={'主档与事件差异.csv':changes,'逐股依赖.csv':detail,'五榜变动.csv':orders}
    with TemporaryDirectory(dir=OUT) as td:
        tmp=Path(td)
        for k,v in tables.items():csvfile(tmp/k,v)
        manifest={k:sha(tmp/k) for k in tables}
        for k,v in manifest.items():
            if not (OUT/k).exists():(tmp/k).rename(OUT/k)
            check(sha(OUT/k)==v,'artifact')
    info=dict(program=sha(CODE),engine=sha(ENGINE),pins=pins,files=manifest,tally=tally,changed_days=days,
          returns_read=False,formal=False,grade='C',scope='真实短线同日两次收件的离线复现。长线只有一期，检验类别与换券修正，不代表新月实收。风险递推核对原快照分支，展示沿用独立风险限制。')
    if not REPORT.exists():write(REPORT,info)
    check(read(REPORT)==info,'readback')
    record('03',REPORT)
    print(REPORT,sha(REPORT),days,tally,len(changes)-1)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run(sys.argv[1] if len(sys.argv)==2 else None)
