"""Rebuild midranks without production ranking code. Inspect historical ordering changes without labels."""
from collections import Counter
from fractions import Fraction as F
from itertools import groupby
from pathlib import Path
from center import M,read,sha,write,guard,check,external_output_lock
from trial_v32 import task_check,record,LABELS
from verify_trial_v32 import rows
from watch_transition_v321 import REPORT,OUT,HR,SR,RR

CODE=Path(__file__).resolve()
RESULT=OUT/('独立复核-'+sha(CODE)[:12]+'.json')


def midpoints(data):
    sizes=Counter(data.values())
    used=0
    lookup={}
    for x in sorted(sizes):
        lookup[x]=F(50*(2*used+sizes[x]+1),len(data))
        used+=sizes[x]
    return {k:lookup[x] for k,x in data.items()}


def verify_history(p):
    stats=[]
    changes=[]
    for b in ['动量','追涨','反转']:
        for d,g in groupby(rows(p.parent/(b+'全截面.csv')),lambda r:r['日期']):
            group=list(g)
            keys={r['永久编号']:r for r in group}
            check(len(keys)==len(group)==int(group[0]['初筛数']),'size')
            keep={s:F(r['原百分位']) for s,r in keys.items() if r['原名次'] and not r['本次隔离']}
            calc=midpoints(keep)
            before={int(r['原名次']):s for s,r in keys.items() if r['原名次']}
            after=sorted(keep,key=lambda s:(-keep[s],s))
            check(len(before)==int(group[0]['原评分数']) and len(after)==int(group[0]['新评分数']),'coverage')
            check(set(before)==set(range(1,len(before)+1)),'order')
            for s,r in keys.items():
                if s not in keep:
                    check(not r['隔离后名次'] and not r['隔离后百分位'] and (r['本次隔离'] or r['原缺口']),'missing')
                else:
                    pos=int(r['隔离后名次'])
                    check(1<=pos<=len(after) and after[pos-1]==s and abs(float(r['隔离后百分位'])-calc[s])<1e-9,'order or ties')
            for i in range(1,21):
                if before[i]!=after[i-1]:changes.append((d,b,i,before[i],after[i-1]))
            stats.append(len(keys))
    check(changes==[(r['日期'],r['分支'],int(r['名次']),r['原编号'],r['隔离后编号']) for r in rows(p.parent/'前20变动.csv')],'changes')
    return [len(stats),sum(stats),len(changes)]


def current():
    risk={(r['频率'],r['永久编号']):r for r in rows(RR.parent/'逐股风险.csv')}
    seats=rows(OUT/'逐席风险与依据.csv')
    detail=[]
    groups=[]
    for i,(k,label) in enumerate(LABELS.items()):
        table=rows(OUT/(k+'.csv'))
        base=Path(table[0]['数据来源'])
        original=rows(base/(k+'.csv'))
        raw={r['永久ID']:r for r in rows(base/'输入明细.csv')}
        byid={r['永久ID']:r for r in table}
        excluded={'SHARADAR:644475','SHARADAR:640301'} if i==0 else set()
        ids={r['永久ID'] for r in original if r['名次']}-excluded
        check(len(byid)==len(table)==len(original) and set(byid)==set(raw)=={r['永久ID'] for r in original},'row loss')
        check(ids=={s for s,r in byid.items() if r['名次']},'coverage')
        groups.append(ids)
        parts=[]
        if i!=1:
            a,b=('2025-11-28','2026-10-30') if i<3 else ('2026-12-01','2026-12-15')
            parts.append(midpoints({s:(-1 if i==4 else 1)*F(raw[s][b])/F(raw[s][a]) for s in ids}))
        if i in [1,2]:
            parts.append(midpoints({s:F(raw[s]['毛利USD'].removeprefix("'"))/F(raw[s]['总资产USD']) for s in ids}))
        scores={s:sum(p[s] for p in parts)/len(parts) for s in ids}
        order=sorted(ids,key=lambda s:(-scores[s],s))
        check(order==[r['永久ID'] for r in table[:len(ids)]] and table[:20]==rows(OUT/(k+'-Top20.csv')),'ordered')
        check(order[:20]==[r['永久ID'] for r in original[:20]]==[r['永久ID'] for r in seats if r['榜单']==label],'seats')
        for j,r in enumerate(table,1):
            s=r['永久ID']
            v=risk['long' if i<3 else 'short',s]
            check(v['复查NATR14%']==r['NATR14%'] and v['复查结果']==r['风险核验'] and v['观察日']<=r['信号日'],'risk mismatch')
            if s in ids:
                check(int(r['名次'])==j and abs(scores[s]-float(r['百分位得分']))<1e-7,'rank')
            else:
                check(not r['百分位得分'] and r['入榜依据或未评分原因'],'reason')
        detail.append([len(table),len(order),sum(r['复核前百分位']!=r['百分位得分'] for r in table[:20])])
    check(groups[2]==groups[0]&groups[1] and groups[3]==groups[4],'denominators')
    return detail


def main():
    guard(RESULT)
    task_check()
    check(sha(REPORT)=='70a4a3de01fc46de08f5c40be54981b4f43ea41e6d6f50e9ce4f21085ef75db4','source')
    for f,h in read(REPORT)['pins'].items():check(sha(Path(f))==h,'input')
    for p in [REPORT,RR,HR,SR]:
        doc=read(p)
        check(not doc['formal'] and not doc['returns_read'],'scope')
        for k,v in doc['files'].items():check(sha(p.parent/k)==v,'integrity')
    results=dict(code=sha(CODE),source=sha(REPORT),history=[verify_history(p) for p in (HR,SR)],current=current(),
                 scope='原历史百分位分组独立重算隔离后名次与百分位。按快照端点、年报金额重算五榜。风险核对值和日期，不验证证券全资格或策略有效性。',formal=False,returns_read=False)
    if not RESULT.exists():write(RESULT,results)
    check(read(RESULT)==results,'readback')
    record('05',RESULT)
    print(RESULT,sha(RESULT),results)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()

