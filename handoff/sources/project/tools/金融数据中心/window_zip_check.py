"""Independently replay each frozen trading-day input flag from original ZIPs. No allocations outside T7 and RAM."""
from array import array
from collections import Counter
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,V,read,check,guard,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from key_clock_prices import unpack,OUT as RAW
from window_inputs import OUT as SOURCE,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'首批行情原包差异复算'/sha(SCRIPT)[:16]/SOURCE.name
FINAL=OUT/'原包'
REPORT=FINAL/'逐位复算.json'
REFERENCE='f6349ff4c7d6479aa71f460152caad6eab7cf3146ead4526dcf62cb8542a275d'
POLICY=dict(BASE,目标='逐行验证两版 2014 至 2025 年的行情窗口。独立比较价格文本与精确十进制，标记实际数值差。',
    输入='两版原始股票和主档 ZIP，原日历及已登记的年度逐位置对照。',
    判断规则='原包单独解析，按各版本的唯一持久编号取全部日期。价格字节不同才计算十进制差。空日期、重复、非唯一关系不得当作匹配。',
    输出='各年差异、逐日数值位图、旧版独有与新版独有行，非研究主档内的记录数保留。仅原始输入影响。',
    独立验收='原包不读分区价格。重算每个位置的标记与两版映射，检查所有文本标记、汇总以及反例。')
def basis():
    ref=SOURCE/'价格核对.json'
    proof=read(ref)
    check(sha(ref)==REFERENCE and sha(SOURCE/'范围.json')==proof['binding'] and
          sha(RAW/'范围.json')=='7bb3aa007eea35d77314b08c1787aef835700dcf3a76525f08c181634a508ab9','原件绑定')
    c=read(SOURCE/'范围.json')
    check(c['program']==sha(SCRIPT.with_name('window_inputs.py')) and c['plan']==sha(PLAN) and
          c['snapshot']==V and c['version']==RULE and len(proof['parts'])==12,'版本')
    annual={}
    for y,h in proof['parts'].items():
        p=SOURCE/y/'年度.json'
        v=read(p)
        check(sha(p)==h and v['binding']==proof['binding'] and sha(p.parent/'端点.bin')==v['file'],'年度标签')
        annual[y]=v
    return c,annual

def fields(a,b,exact):
    close,hi,lo,adj=a
    other,h,l,alt=b
    def diff(x,y):return x!=y and (not exact or Decimal(x.decode('ascii'))!=Decimal(y.decode('ascii')))
    return 3+4*diff(close,other)+8*(diff(hi,h) or diff(lo,l))+16*diff(adj,alt)

def rebuild(folder,c,annual):
    example=b'1 1 1 2'.split()
    check(fields(example,b'1.0 1 1 2.00'.split(),False)==23 and fields(example,b'1.0 1 1 2.00'.split(),True)==3 and
          fields(example,b'1 1 1.00000000000000001 2'.split(),True)==11,'原精度')
    pos={d:i for i,d in enumerate(c['days'])}
    n=len(pos)
    rows=c['mapping']
    refs=read(RAW/'范围.json')['pairs']
    loc={r[0]:j*n for j,r in enumerate(rows)}
    size=n*len(rows)
    ptr=array('I',[0])*size
    blob=bytearray(b'\0')
    numeric=bytearray(size)
    texts=bytearray(size)
    counts={}
    for lane,j in [('base',1),('snapshot',2)]:
        primary={}
        for role,s,t,*_ in unpack(refs[lane]['tickers'],'tickers'):
            if role=='stocks':
                check(t not in primary,'重码')
                primary[t]=int(s)
        inv={v:k for k,v in primary.items()}
        check(len(inv)==len(primary) and all(inv.get(v[0])==v[j] for v in rows),'主档反向')
        matched=Counter();unmapped=Counter()
        table={t:loc[s] for t,s in primary.items() if s in loc}
        for ordinal,r in enumerate(unpack(refs[lane]['stocks'],'stocks'),1):
            t,d,_,hi,lo,close,_,adj,_,_=r
            if not '2014'<=d[:4]<='2025':continue
            y=d[:4]
            if t not in table:
                unmapped[y,t]+=1
                continue
            k=table[t]+pos[d]
            x=[v.encode('ascii') for v in (close,hi,lo,adj)]
            matched[y]+=1
            if j==1:
                if ptr[k]:raise ValueError('原包重复')
                ptr[k]=len(blob)
                blob.extend(b' '.join(x)+b'\n')
                texts[k]=numeric[k]=1
            else:
                if numeric[k]&2:raise ValueError('后包重复')
                if not ptr[k]:
                    texts[k]=numeric[k]=2
                    continue
                a=ptr[k]
                b=blob.index(10,a)
                old=bytes(blob[a:b]).split(b' ')
                texts[k]=fields(old,x,False)
                numeric[k]=fields(old,x,True) if texts[k]!=3 else 3
        check(ordinal==(45635360 if j==1 else 45761471),'原包分母')
        for year,item in annual.items():
            expect=item['sources']['old' if j==1 else 'new']
            check(matched[year]==expect['mapped'] and sorted([[t,v] for (y,t),v in unmapped.items() if y==year])==expect['unmapped'],'逐年对照')
        counts[lane]=dict(rows=ordinal,selected=sum(matched.values()),other=sum(unmapped.values()))
        print(lane,counts[lane],flush=True)
    annual_stats={}
    for y,meta in annual.items():
        m=meta['n']
        start=next(k for d,k in pos.items() if d.startswith(y))
        group=bytearray()
        exact=bytearray()
        for i in range(start,size,n):
            group.extend(texts[i:i+m])
            exact.extend(numeric[i:i+m])
        check(group==(SOURCE/y/'端点.bin').read_bytes(),'逐项复核 '+y)
        annual_stats[y]=[[x,z,v] for (x,z),v in sorted(Counter(zip(group,exact)).items())]
        check(all(z&x==z for x,z,k in annual_stats[y]),'原数值与文本')
    file=folder/'数值位置.bin'
    file.write_bytes(numeric)
    totals=Counter(numeric)
    singles=[]
    for flag in (1,2):
        k=numeric.find(bytes([flag]))
        cases=Counter()
        while k!=-1:
            owner,d=divmod(k,n)
            cases[owner]+=1
            k=numeric.find(bytes([flag]),k+1)
        singles.extend([[flag,*rows[owner],v] for owner,v in sorted(cases.items())])
    return dict(source=REFERENCE,stats=counts,annual=annual_stats,flags=[list(r) for r in sorted(totals.items())],
         only=singles,file=sha(file),shape=[len(rows),n],eligible=False,corrected=0)

def run():
    guard(OUT,5<<30)
    c,a=basis()
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'范围.json',dict(plan=sha(PLAN),program=sha(SCRIPT),parser=sha(SCRIPT.with_name('key_clock_prices.py')),
         version=RULE,snapshot=V,source=REFERENCE,policy=POLICY))
    if not FINAL.exists():
        with TemporaryDirectory(dir=OUT) as tmp:
            folder=Path(tmp)
            result=rebuild(folder,c,a)
            check(sha(SCRIPT)==read(OUT/'范围.json')['program'],'脚本变动')
            save_new(folder/REPORT.name,dict(binding=mark,**result))
            folder.rename(FINAL)
    report=read(REPORT)
    check(report['binding']==mark and report['file']==sha(FINAL/'数值位置.bin'),'原件核对回读')
    print(REPORT,sha(REPORT),report['flags'],len(report['only']),flush=True)

if __name__=='__main__':
    with external_output_lock(M/'输入窗口原始验收.lock'):
        run()
