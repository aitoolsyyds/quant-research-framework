"""Rebuild midranks without production ranking code. Inspect historical ordering changes without labels."""
from collections import Counter
from fractions import Fraction as F
from itertools import groupby
from pathlib import Path
from center import M,read,sha,write,guard,check,external_output_lock
from trial_v32 import task_check,record,LABELS
from verify_trial_v32 import rows
from class_watch_v321 import REPORT,OUT,PREV,RR,REG,BRIDGE,INDEX
import re,html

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


def current(only_ads):
    data=INDEX.read_text(encoding='utf8')
    cells=[[html.unescape(t) for t in re.findall(r'<td>(.*?)</td>',line)] for line in re.findall(r'<tr>(.*?)</tr>',data) if '<td>' in line]
    check(len(cells)==100,'html')
    registry=rows(REG.parent/'全池登记线索.csv')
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
        if only_ads:
            excluded={r['永久ID'] for r in registry if r['信号日']==table[0]['信号日'] and '存托证券' in r['此前46只封面另核']}
        else:
            excluded={r['永久ID'] for r in registry if r['信号日']==table[0]['信号日'] and r['此前46只封面另核'] not in ('','普通股标题')}
        check(len(excluded)==(8 if only_ads else 23),'scope')
        if i==0:excluded.update({'SHARADAR:644475','SHARADAR:640301'})
        pos,col=('仅隔离存托股名次','仅隔离存托股百分位') if only_ads else ('名次','百分位得分')
        ids={r['永久ID'] for r in original if r['名次']}-excluded
        check(len(byid)==len(table)==len(original) and set(byid)==set(raw)=={r['永久ID'] for r in original},'row loss')
        check(ids=={s for s,r in byid.items() if r[pos]},'coverage')
        groups.append(ids)
        parts=[]
        if i!=1:
            a,b=('2025-11-28','2026-10-30') if i<3 else ('2026-12-01','2026-12-15')
            parts.append(midpoints({s:(-1 if i==4 else 1)*F(raw[s][b])/F(raw[s][a]) for s in ids}))
        if i in [1,2]:
            parts.append(midpoints({s:F(raw[s]['毛利USD'].removeprefix("'"))/F(raw[s]['总资产USD']) for s in ids}))
        scores={s:sum(p[s] for p in parts)/len(parts) for s in ids}
        order=sorted(ids,key=lambda s:(-scores[s],s))
        table.sort(key=lambda r:int(r[pos] or 9999999))
        check(order==[r['永久ID'] for r in table[:len(ids)]] and table[:20]==rows(OUT/(k+'-Top20.csv')),'ordered')
        check(order[:20]==[r['永久ID'] for r in original[:20]]==[r['永久ID'] for r in seats if r['榜单']==label],'seats')
        for j,r in enumerate(table,1):
            s=r['永久ID']
            v=risk['long' if i<3 else 'short',s]
            check(v['复查NATR14%']==r['NATR14%'] and v['复查结果']==r['风险核验'] and v['观察日']<=r['信号日'],'risk mismatch')
            if s in ids:
                check(int(r[pos])==j and abs(scores[s]-float(r[col]))<1e-7,'rank')
            else:
                check(not r[col] and r['入榜依据或未评分原因'],'reason')
            if j<=20 and not only_ads:
                view=cells[i*20+j-1]
                check(view[:4]==[str(j),r['代码'],r['证券名称'],format(float(r[col]),'.2f')],'visible rank')
                check(view[-1]==r['风险核验'] and seats[i*20+j-1]['百分位得分']==r[col],'visible risk')
        detail.append([len(table),len(order),sum(r['换券复核百分位']!=r[col] for r in table[:20])])
    check(groups[2]==groups[0]&groups[1] and groups[3]==groups[4],'denominators')
    return detail



def main():
    task_check()
    guard(RESULT)
    check(sha(REPORT)=='f15477c7f017fe1fc41af088abf215c8da4a73153bbcf491ae79cedb92b23732','source')
    meta=read(REPORT)
    check(meta['grade']=='C' and not meta['formal'] and not meta['returns_read'],'scope')
    for p,h in meta['pins'].items():check(sha(Path(p))==h,'inputs')
    for k,v in meta['files'].items():check(sha(OUT/k)==v,'files')
    proof=dict(code=sha(CODE),source=sha(REPORT),ads_only=current(True),all_holds=current(False),formal=False,returns_read=False,
               scope='两种口径独立重算原始端点和毛利的评分，核对前20与HTML显示排名。资格及收益仍待核。')
    if not RESULT.exists():write(RESULT,proof)
    check(read(RESULT)==proof,'proof')
    record('03',RESULT)
    print(RESULT,sha(RESULT),proof)

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
