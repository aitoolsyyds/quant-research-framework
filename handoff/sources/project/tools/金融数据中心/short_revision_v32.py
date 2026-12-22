"""07T sensitivity only. Freeze the initial eligible set and 15 Dec endpoint. Never replace a stored rank."""
from fractions import Fraction as F
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import defaultdict
from center import M, external_output_lock, sha, read, write, check, guard
from trial_v32 import TARGET, task_check, csvfile, record
from verify_trial_v32 import rows
from trial_risk_v32 import frame, parts, clock
from normalize import connect

def source(db,pins):
    folder,doc,files,pool=frame('short',pins)
    t0,t1=doc['days'][0],doc['days'][-1]
    cutoff=clock(doc['cutoff'])
    pkeys=defaultdict(list)
    for t,s in db.execute("""select ticker,permaticker from read_parquet(?) where "table"='stocks'""",
        [parts('tickers',cutoff,pins)]).fetchall():pkeys[t].append('SHARADAR:'+s)
    stocks=[p for p in parts('stocks',cutoff,pins) if '/year=2026/' in p]
    before={}
    for t,p,vol,lo,hi,stamp in db.execute("select ticker,close,volume,low,high,lastupdated from read_parquet(?) where date=?",
                                        [stocks,t0]).fetchall():
        check(t not in before,'duplicate')
        if p and vol and lo and hi and stamp and stamp<='2026-12-12' and F(vol)>0 and 0<F(lo)<=F(p)<=F(hi):before[t]=F(p)
    inputs={r['永久ID']:r for r in rows(folder/'输入明细.csv')}
    ranked=[r for r in rows(folder/'roc10_trend.csv') if r['名次']]
    check(len(ranked)==doc['boards']['roc10_trend']['scored']==doc['boards']['roc10_reversal']['scored'],'scope')
    common={}
    held=[]
    for r in ranked:
        t,s=r['代码'],r['永久ID']
        a,b=F(inputs[s][t0]),F(inputs[s][t1])
        check(pool[t]['security_id']==s and inputs[s]['代码']==t and not inputs[s]['待核事项']
              and abs((b/a-1)*100-F(r['ROC10%'].lstrip("'")))<=F(1,10**8),'price or event drift')
        if pkeys[t]!=[s] or t not in before:
            held.append([s,t,'旧代码或身份不一致' if pkeys[t]!=[s] else '旧价缺失、无交易或存在异常'])
        else:common[s]=(t,before[t],a,b)
    return folder,doc,common,held

def measure(folder,doc,common):
    impact={}
    detail={}
    for key,side in [('roc10_trend',-1),('roc10_reversal',1)]:
        actual=[r['永久ID'] for r in rows(folder/(key+'.csv')) if r['名次']]
        old,new=[sorted(common,key=lambda s:(side*common[s][3]/common[s][i],s)) for i in [1,2]]
        check(new==[s for s in actual if s in common],'replay order')
        indices={s:i for i,s in enumerate(old,1)}
        changes=[(s,indices[s],i) for i,s in enumerate(new,1) if indices[s]!=i]
        impact[key]=dict(common=len(new),full_scored=len(actual),current_top20_on_common=sum(s in common for s in actual[:20]),
            moved=len(changes),max_move=max([abs(i-j) for _,i,j in changes] or [0]),
            prior_top=[common[s][0] for s in old[:20]],revised_top=[common[s][0] for s in new[:20]],
            replaced=len(set(new[:20])-set(old[:20])),reordered=sum(a!=b for a,b in zip(old[:20],new[:20])))
        for i,s in enumerate(new,1):detail.setdefault(s,[]).extend([indices[s],i])
    table=[['永久ID','代码','12月1日旧收盘','12月1日新收盘','12月15日固定收盘','起点收盘有变化','共同样本追涨旧名次','追涨新名次','反转旧名次','反转新名次']]
    for s in sorted(common):
        t,old,new,end=common[s]
        table.append([s,t,float(old),float(new),float(end),int(old!=new),*detail[s]])
    return table,impact

def run():
    task_check()
    pins={}
    with connect() as db:folder,doc,common,held=source(db,pins)
    check(len(common)+len(held)==doc['boards']['roc10_trend']['scored'],'denominator')
    table,impact=measure(folder,doc,common)
    digest=sha(Path(__file__))
    dst=TARGET/('短线行情修订影响-'+digest[:12])
    guard(dst)
    with TemporaryDirectory(dir=TARGET) as scratch:
        tmp=Path(scratch)/'impact'
        tmp.mkdir()
        csvfile(tmp/'同池名次.csv',table)
        csvfile(tmp/'不可比.csv',[['永久ID','代码','原因']]+held)
        summary=dict(grade='C',formal=False,method='固定本次已评分名单、12月15日收盘及身份，仅将12月1日收盘切换成同源旧版。共同样本各按原始涨幅和永久ID排序。不可比项保留，原榜不变，不使用后续收益。',
           code=digest,inputs=pins,excluded=len(held),changed=sum(r[5] for r in table[1:]),impact=impact,
           files={p.name:sha(p) for p in sorted(tmp.iterdir())})
        write(tmp/'修订诊断.json',summary)
        if not dst.exists():tmp.rename(dst)
        check(read(dst/'修订诊断.json')==summary and all(sha(dst/k)==v for k,v in summary['files'].items()),'result')
        check(len(rows(dst/'同池名次.csv'))==len(common) and len(rows(dst/'不可比.csv'))==len(held),'rows')
        record('03',dst/'修订诊断.json')
        print(dst,sha(dst/'修订诊断.json'),len(common),len(held),summary['changed'])
        for k,v in impact.items():print(k,{a:b for a,b in v.items() if not isinstance(b,list)})
        print([r[1:] for r in table[1:] if r[5] and min(r[6:])<=20])
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()
