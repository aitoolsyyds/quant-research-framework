"""Reconstruct fiscal windows directly from the vendor zip with a separate parser and Python integers."""
import io,csv,zipfile
from pathlib import Path
from collections import Counter,defaultdict
from datetime import date
from center import V,M,guard,read,sha,external_output_lock,check
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from filing_quarter_sums import DATA,REPORT,SCOPE,POLICY as BASE
from filing_case_sources import OUT as ZIP
SCRIPT=Path(__file__)
OUT=WORK/'四季原包独立验算'/sha(SCRIPT)[:16]
PROOF=OUT/'原包复算.json'
OLD=DATA.parents[2]/'dde3abdbac79d24f'/'逐项'
POLICY=dict(BASE,独立验收='Python 按原包逐个代码、财年、季度回溯。比较所有窗口原值、季度计数、对齐、缺值、金额差异与覆盖。只在相同代码和实际期末去重统计，不据此跨版本合并证券。')
def expected(ticker,dim,day,fp,values,groups):
    yr=int(fp[:4]);qn=4 if dim=='MRY' else int(fp[-1])
    slot=yr*4+qn
    sizes=[];dates=[];selected=[]
    for _ in range(4):
        hits=groups.get((yr,qn),[])
        sizes.append(len(hits))
        if len(hits)==1:
            end,amounts=hits[0]
        else:
            end=None;amounts=(None,None,None)
        dates.append(end);selected.append(amounts)
        qn-=1
        if qn==0:yr-=1;qn=4
    missing=0 in sizes;ambiguous=any(n>1 for n in sizes)
    if None in dates:state='UNRESOLVED'
    elif dates[0]!=day:state='END_DIFFERENT'
    elif any(a<=b for a,b in zip(dates,dates[1:])):state='ORDER'
    else:state='ALIGNED'
    sums=tuple(None if None in col else sum(col) for col in zip(*selected))
    gaps=tuple(a-b if state=='ALIGNED' and a is not None and b is not None else None for a,b in zip(values,sums))
    return (ticker,dim,day,fp,slot,*values,*(x for pair in zip(sizes,dates) for x in pair),*sums,missing,ambiguous,
            state,*gaps,any(g for g in gaps if g is not None),None not in gaps)
def run():
    guard(OUT,4<<30)
    doc=read(REPORT)
    check(sha(REPORT)=='06106c53d3876e436b52bb85bfff253b96d895899ef23ff6ebeb637f18912485'
       and sha(SCOPE)==doc['binding'] and sha(DATA)==doc['data'] and sha(OLD/REPORT.name)=='5567e5967f5ee08512ebb7a0dcd65d3b1f2e25b1ff5c534ef6e3a4158121961d'
       and sha(OLD/DATA.name)==read(OLD/REPORT.name)['data'],'两次筛查')
    ref=read(ZIP/'范围.json')['files']['snapshot']
    check(sha(Path(ref['path']))==ref['digest']=='62d1836aa8088f9d0acd9b843b73b86701e99a83105a011d363c155d5cd1f11c','原包')
    quarters=defaultdict(lambda:defaultdict(list));targets=defaultdict(dict)
    counts=Counter()
    with zipfile.ZipFile(ref['path']) as z,io.TextIOWrapper(z.open('fundamentals.csv'),encoding='utf-8-sig',newline='') as f:
        stream=csv.reader(f,strict=True)
        head=next(stream)
        idx=[head.index(c) for c in ('ticker','reportperiod','fiscalperiod','revenue','cor','gp')]
        check(len(head)==112 and head[1]=='dimension','字段')
        for row in stream:
            dim=row[1];counts[dim]+=1
            if len(row)!=len(head):raise ValueError('原包列数')
            if dim not in ('MRQ','MRT','MRY'):continue
            t,dt,fp,r,c,g=[row[i] for i in idx]
            values=tuple(int(x) if x else None for x in (r,c,g))
            day=date.fromisoformat(dt)
            if dim=='MRQ':
                yr,qn=fp.split('-Q')
                quarters[t][int(yr),int(qn)].append((day,values))
            else:
                check((dim,day) not in targets[t],'重复目标')
                targets[t][dim,day]=(fp,values)
    check(counts==doc['totals'],'输入覆盖')
    print(counts,flush=True)
    gaps={};rows=Counter();flags=Counter();checked=0
    with connect() as db:
        both=db.execute('select count(*) from read_parquet(?) a join read_parquet(?) b using(ticker,dimension,day_end) where a is distinct from b',[str(DATA),str(OLD/DATA.name)]).fetchone()
        check(both==(0,) and db.execute('select count(*),count(distinct (ticker,dimension,day_end)) from read_parquet(?)',[str(OLD/DATA.name)]).fetchone()==(949530,949530),'原类型试验')
        cur=db.execute('select * from read_parquet(?)',[str(DATA)])
        while batch:=cur.fetchmany(8000):
            for x in batch:
                t,d,end=x[:3];fp,values=targets[t].pop((d,end))
                exp=expected(t,d,end,fp,values,quarters[t])
                if x!=exp:raise ValueError('原包差异 '+str((x,exp)))
                checked+=1
                rows[d]+=1
                flags[exp[21]]+=1
                if exp[-2]:
                    k=(t,end)
                    if k in gaps:check(gaps[k]==exp[-5:-2],'同一时期差额不同')
                    gaps[k]=exp[-5:-2]
    check(not any(targets.values()) and checked==949530 and rows['MRY']==counts['MRY'] and rows['MRT']==counts['MRT'],'目标')
    check(gaps['DLHC',date(2003,9,30)]==(69306000,60474000,8832000),'反例')
    masks=Counter(''.join('?' if x is None else '1' if x else '0' for x in amounts) for amounts in gaps.values())
    result=dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),policy=POLICY,source=sha(REPORT),
       raw=ref,prior=sha(OLD/REPORT.name),counts=dict(counts),checked=checked,alignment=dict(flags),
       unique_dates=len(gaps),symbols=len({t for t,_ in gaps}),masks=dict(masks),eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),checked,flags,len(gaps),masks,flush=True)
    check(read(PROOF)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
