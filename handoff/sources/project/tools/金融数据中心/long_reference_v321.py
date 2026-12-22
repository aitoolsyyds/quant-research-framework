"""C sensitivity only. Hold original cross-sections and compare 12 end-of-month observations."""
from pathlib import Path
from datetime import datetime
from collections import Counter,defaultdict
from tempfile import TemporaryDirectory
from fractions import Fraction as F
from hashlib import sha256
from time import perf_counter
from gap_alias_v321 import OUT as BASE,REPORT as ANCHOR,BRANCH,LATEST,LONG,MODES3
from center import M,guard,sha,read,write,check,external_output_lock
from trial_v32 import bind,data,task_check,rank,record,csvfile
from verify_trial_v32 import rows
from normalize import connect
CODE=Path(__file__).resolve()
OUT=LATEST.parent/('长线报价敏感性-'+sha(CODE)[:12])
REPORT=OUT/'月末价格对照.json'

def run(td):
    task_check()
    pins={}
    bind(ANCHOR,'264229185854ab974c23f0236c8a3f05f63420cd3f43c20aa3f01c126e9bb61b',pins)
    for n,h in read(ANCHOR)['files'].items():bind(BASE/n,h,pins)
    for p,h in read(ANCHOR)['pins'].items():bind(Path(p),h,pins)
    with connect() as db:
        meta,_,pool,quotes,actions,reports=data('long',db,pins)
    days=meta['signal_days']
    check(days[0]=='2025-11-28' and days[-1]=='2026-10-30' and len(days)==12,'horizon')
    stamps={datetime.strptime(d,'%Y-%m-%d').strftime('%m/%d/%Y').encode():d for d in days}
    org=[rows(LATEST.parent/(k+'.csv')) for k in LONG]
    sets=[{x['代码'] for x in group if x['名次']} for group in org]
    check([len(v) for v in sets]==[1915,746,665] and sets[0]&sets[1]==sets[2],'fixed')
    inventory=rows(BASE/'物理件.csv')
    ref=defaultdict(dict)
    spans=defaultdict(dict)
    for entry in inventory:
        t,m=entry['代码'],entry['口径']
        p=BRANCH/'raw/kibot'/m/(t+'.csv')
        raw=p.read_bytes()
        check(sha256(raw).hexdigest()==entry['SHA256'],'raw')
        lines=raw.splitlines()
        start,end=[datetime.strptime(line[:10].decode(),'%m/%d/%Y').date().isoformat() for line in [lines[0],lines[-1]]]
        check(start==entry['文件起点'] and end==entry['文件终点'] and len(lines)==int(entry['行数']),'files')
        spans[t][m]=(start,end)
        if t not in sets[0] or m!='full':continue
        for i,line in enumerate(lines,1):
            if line[:10] not in stamps:continue
            d=stamps[line[:10]]
            date_,o,h,l,c,v=[a.decode() for a in line.split(b',')]
            check(d not in ref[t] and stamps[date_.encode()]==d,'duplicate')
            ref[t][d]=(i,c,v,0<F(l)<=F(c)<=F(h) and F(v)>0)
    aliases=rows(BASE/'两期全池.csv')
    bad=Counter()
    for a in aliases:
        t=a['代码']
        for mode,field in zip(MODES3,['原价件','拆股件','综合调整件']):
            span=spans[t].get(mode)
            label='无件' if not span else ('全段早于首日' if span[1]<a['供应商首日'] else '晚于末日' if span[0]>a['供应商末日'] else '起点在首日前' if span[0]<a['供应商首日'] else '日期相交')
            check(a[field]==label,'intersection')
            if label=='全段早于首日':
                bad[a['日期']+mode]+=1
                check(not a['实际前20席'],'leader')
    check(len(inventory)==7941 and len(aliases)==5283,'size')
    before={}
    after={}
    log=['永久ID 代码 日期 原复权收盘 同码综合调整件行 同码参考收盘 同码量 状态'.split()]
    delta=['永久ID 代码 12日检查 原动量百分比 同码价格变化百分比 变化百分点 最大月间倍率相对差百分比'.split()]
    flags=Counter()
    mask={}
    for t,s in sorted(pool.items()):
        sid=s['security_id']
        gp=F(reports[t][1])/F(reports[t][2]) if t in sets[1] else None
        old=new=None
        if t in sets[0]:
            ok=True
            direct=[]
            observed=[]
            for d in days:
                check(s['vendor_first_price_date']<=d<=s['vendor_last_price_date'],'date')
                direct.append(F(quotes[t][d][0]))
                nth,c,v,good=ref[t].get(d,('','','',False))
                note='可作数值对照' if good else '当日无同码行' if not nth else '量或价格异常'
                log.append([sid,t,d,quotes[t][d][0],nth,c,v,note])
                if not good:ok=False
                else:observed.append(F(c))
            old=direct[-1]/direct[0]-1
            new=old
            err=None
            if ok:
                new=observed[-1]/observed[0]-1
                err=max(abs(observed[j]*direct[j-1]/(direct[j]*observed[j-1])-1) for j in range(1,len(days)))
            note='同码12日齐，未验连续性' if ok else '参考不足，保留原值'
            mask[sid]=ok
            flags[note]+=1
            delta.append([sid,t,note,float(100*old),float(100*new) if ok else '',float(100*(new-old)) if ok else '',float(err*100) if ok else ''])
        before[sid]=dict(t=t,price=old,gp=gp)
        after[sid]=dict(t=t,price=new,gp=gp)
    stats={}
    for i,k in enumerate(LONG):
        first,pct,_=rank(before,i)
        last,scores,_=rank(after,i)
        original=[r for r in org[i] if r['名次']]
        check(first==[r['永久ID'] for r in original] and set(first)==set(last),'replay '+k)
        check(all(abs(float(pct[r['永久ID']])-float(r['百分位得分']))<1e-7 for r in original),'score')
        newrank={s:n for n,s in enumerate(last,1)}
        table=['永久ID 代码 原名次 对照名次 原分数 对照分数 参考行情状态'.split()]
        for n,s in enumerate(first,1):
            table.append([s,before[s]['t'],n,newrank[s],float(pct[s]),float(scores[s]),'无需行情' if i==1 else '12日齐' if mask[s] else '保留原值'])
        stats[k]=dict(scored=len(first),ref_count=sum(mask[s] for s in first) if i!=1 else None,
            prior_top_coverage=sum(mask[s] for s in first[:20]) if i!=1 else None,changed=sum(n!=newrank[s] for n,s in enumerate(first,1)),
            kept=len(set(first[:20])&set(last[:20])),removed=[before[s]['t'] for s in first[:20] if s not in last[:20]],
            entered=[before[s]['t'] for s in last[:20] if s not in first[:20]])
        csvfile(td/(k+'-敏感性.csv'),table)
    csvfile(td/'12个月末逐项.csv',log)
    csvfile(td/'价格差异.csv',delta)
    return dict(grade='C',formal=False,returns_read=False,signal='2026-11-30',pins=pins,code=sha(CODE),files={p.name:sha(p) for p in td.iterdir()},
       days=days,flags=dict(flags),alias_before=dict(bad),boards=stats,scope='仅为同代码报价敏感度试验，不合并身份。Kibot full 请求不证明调整口径。12日完整才比较，其他键按原值固定，不签发新名单或更正。')
if __name__=='__main__':
    guard(OUT,4<<30)
    t=perf_counter()
    with external_output_lock(M/'V3.2.lock'),TemporaryDirectory(dir=LATEST.parent) as tmp:
        td=Path(tmp)
        doc=run(td)
        write(td/REPORT.name,doc)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==doc and all(sha(OUT/n)==h for n,h in doc['files'].items()),'output')
        record('03',REPORT)
        print(REPORT,sha(REPORT),doc['flags'],doc['boards'],round(perf_counter()-t,2))
