"""Check the EV order experiment against raw filings without using output amounts to select dates."""
from bisect import bisect_right
from collections import Counter,defaultdict
import csv
from decimal import Decimal as D, getcontext, ROUND_HALF_UP
import io
from pathlib import Path
import tempfile
from zipfile import ZipFile

from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE,SNAP
from evidence import save_new,acquisition
from normalize import connect
from daily_intervals import OUT as ALT, sources, COLUMNS
from daily_rebuild import OUT as FIRST, POLICY as PRIOR

SCRIPT=Path(__file__)
OUT=WORK/'每日金额异常定位'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='用十进制原数复查企业价值取整次序，并核对剩余差异与季度、年度、滚动期间及同日披露的关系。',
 范围='全量保留两路企业价值对照。复查先舍入后仍在显示范围外的所有键，另取每个交易日中按证券码排序的首行及固定散列样本。',
 输入='原始财报 ZIP 的 ARQ、ARY、ART 明细，D003 同日价格、D006 原值、全部初次及区间复核结果。',
 判断规则='按公告日期单独择取最新滚动、季度与年度披露。更晚的季度或年度资产负债表仅作备选试验。同一时刻不按金额择优。不采用重述及未来记录。',
 独立验收='按原包二分查找、精确 Decimal 重建全部七项，以及企业价值取整顺序。验证独立输入、状态、样本数量及全部超界键。',
 输出='日期、原件行号、主条件、备选条件、同日时点标记、范围与未解释差异。金额吻合也不自动选用。',
 完成条件='全覆盖实验组与分层对照逐键一致。部分证据，保留全部原值及原口径。')

def load():
    index=read(SNAP)['fundamentals']
    path=Path(index['path'])
    table=acquisition()['tables']['fundamentals']
    check(sha(path)==table['sha256'],'archive')
    rows=defaultdict(list)
    pos=[index['fields'].index(name) for name in ['ticker','dimension','date','reportperiod','sharesbas','sharefactor',
      'debtusd','cashnequsd','equityusd','revenueusd','netinccmnusd','ebitusd','ebitdausd']]
    with ZipFile(path) as data,data.open(data.namelist()[0]) as fd:
        lines=csv.reader(io.TextIOWrapper(fd,encoding='utf-8-sig',newline=''),strict=True)
        check(next(lines)==index['fields'],'fields')
        for n,r in enumerate(lines,1):
            if r[pos[1]] in ('ART','ARQ','ARY'):
                a,b,day,period,*rest=[r[p] for p in pos]
                rows[a,b].append((int(day.replace('-','')),n,period,rest))
    check(n==table['rows'],'ZIP rows')
    for lst in rows.values():
        lst.sort()
        check(len(lst)==len({item[0] for item in lst}),'date collision')
    return rows,table['sha256']

def before(idx,ticker,dim,day):
    lst=idx.get((ticker,dim),())
    i=bisect_right(lst,(day+1,))-1
    return lst[i] if i>=0 else None

def classify(row,px,observed):
    def compute(field,x):
        if not observed[field]:
            return 4
        if not px:
            return 5
        if D(px)<=0:
            return 11
        if row is None:
            return 6
        if m is None:
            return 7
        if field in (1,5,6) and ev is None:
            return 8
        if x is None:
            return 9
        if x==0:
            return 10
        amount=ev if field in (1,5,6) else m
        delta=abs(D(observed[field])*x-amount)
        lim=abs(x)*D('0.05')
        return 0 if not delta else 1 if delta<lim else 2 if delta==lim else 3
    data=[D(v) if v else None for v in row[3]] if row else [None]*9
    m=ev=None
    alt=4
    shares,factor,debt,cash,*div=data
    if px and D(px)>0 and shares and shares>0 and factor and factor>0:
        m=D(px)*shares*factor
        if debt is not None and cash is not None:
            ev=m+debt-cash
            if observed[1]:
                quantized=m.quantize(D('1E5'),rounding=ROUND_HALF_UP)
                gap=abs(D(observed[1])*1000000-(quantized+debt-cash))
                alt=3 if abs(quantized-m)==50000 else 0 if gap<50000 else 1 if gap==50000 else 2
    results=[compute(i,x) for i,x in enumerate([D(1000000),D(1000000),*div])]
    return results,alt

def controls():
    f=(20000315,1,'1999-12-31',['1000000','1','10001','0','-1000000','','0','0','1000000'])
    idx={('X','ART'):[f]}
    check(before(idx,'X','ART',20000315)==f and before(idx,'X','ART',20000314) is None,'lookup')
    o=['1.0','1.0','-1.0','2.0','1.0','','0.9']
    check(classify(f,'1.04',o)==([1,3,1,9,10,4,3],0),'rounding')
    check(classify(f,'1.05',o)[1]==3 and classify(f,None,o)[0][0]==5,'ties')

def review(d,y,cfg,idx,folder):
    for name,path in [('flags',FIRST/y/'每日核对.parquet'),('rounding',ALT/y/'企业价值顺序.parquet'),
                    ('obs',cfg['paths']['daily'][y]),('prices',cfg['paths']['stocks'][y])]:
        d.read_parquet(str(path),hive_partitioning=False).create_view(name,replace=True)
    d.execute("""create or replace temp table sampled as
       select * from (select *,min(ticker) over(partition by trade_day) as initial from flags join rounding using(ticker,trade_day))
       where snapped=2 or ticker=initial or hash(ticker,trade_day)%1009=0""")
    fields=','.join('o.'+k for k in COLUMNS)+','+','.join('s.'+k for k in COLUMNS)
    q=d.execute(f"""select s.ticker,s.trade_day::varchar,s.filed::varchar,s.period::varchar,p.close,s.snapped,{fields}
          from sampled s join obs o on s.ticker=o.ticker and s.trade_day::varchar=o.date
          left join prices p on o.ticker=p.ticker and o.date=p.date order by 1,2""")
    total=0
    bands=Counter()
    regions=Counter()
    path=folder/'复查.csv'
    with path.open('w',newline='') as stream:
        writer=csv.writer(stream)
        writer.writerow('ticker date art_row arq_row ary_row previous_art_row source_result snapped_result balance_sheet same_day'.split())
        while batch:=q.fetchmany(10000):
            for ticker,date,filed,period,price,snapped,*nums in batch:
                ymd=int(date.replace('-',''))
                a,b,c=(before(idx,ticker,k,ymd) for k in ('ART','ARQ','ARY'))
                check((not a and filed is None and period is None) or (a and a[0]==int(filed.replace('-','')) and a[2]==period),'raw date')
                codes,alternate=classify(a,price,nums[:7])
                check(codes==nums[7:] and alternate==snapped,'raw amounts '+ticker+' '+date)
                prev=before(idx,ticker,'ART',ymd-1) if a and a[0]==ymd else None
                state='CONTROL'
                if snapped==2:
                    latest=max((r[0] for r in (a,b,c) if r),default=0)
                    choices=[r for r in (b,c) if r and r[0]==latest]
                    if a[0]==latest:
                        state='SAME_DATE'
                        if any(r[3][:4]!=a[3][:4] for r in choices):
                            state='SAME_DAY_CONFLICT'
                    elif len({tuple(r[3][:4]) for r in choices})!=1:
                        state='AMBIGUOUS'
                    elif choices[0][2]<period:
                        state='EARLIER_PERIOD'
                    else:
                        state=['NEWER_INSIDE','NEWER_TIE','NEWER_OUTSIDE','NEWER_MC_TIE','NEWER_MISSING'][classify(choices[0],price,nums[:7])[1]]
                    bands[(codes[1],state)]+=1
                regions[(codes[1],snapped)]+=1
                writer.writerow([ticker,date,*[r[1] if r else '' for r in (a,b,c,prev)],codes[1],snapped,state,int(bool(a and a[0]==ymd))])
                total+=1
    check(total==d.execute('select count(*) from sampled').fetchone()[0],'sample join')
    out=folder/'复查.parquet'
    d.execute(f"""copy (select * from read_csv('{path}',header=true,all_varchar=true,null_padding=false))
             to '{out}' (format parquet, compression zstd)""")
    d.read_parquet(str(out),hive_partitioning=False).create_view('checked',replace=True)
    check(d.execute('select count(*),count(distinct (ticker,date)) from checked').fetchone()==(total,total),'row count')
    check(not d.execute("""select ticker,trade_day::varchar,ev,snapped from sampled
            except all select ticker,date,source_result::int,snapped_result::int from checked limit 1""").fetchone(),'replay')
    path.unlink()
    return dict(samples=total,scope=sum(bands.values()),stats=[[*k,n] for k,n in sorted(bands.items())],
      regions=[[*k,n] for k,n in sorted(regions.items())],sha256=sha(out),differences=0,eligible=False)

def run():
    getcontext().prec=74
    controls()
    guard(OUT,8<<30)
    cfg=sources()
    first=read(Path(cfg['first']))
    part=ALT/'全期复核.json'
    au=read(part)
    check(au['binding']==sha(ALT/'规则.json') and read(ALT/'规则.json')==cfg and au['complete_scope'] and
          set(first['parts'])==set(au['parts']),'scope')
    OUT.mkdir(parents=True,exist_ok=True)
    rulefile=OUT/'范围.json'
    cfg2=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,prior=sha(part),
              archive=acquisition()['tables']['fundamentals']['sha256'])
    key=save_new(rulefile,cfg2)
    index=None
    receipts={}
    totals=Counter()
    groups=Counter()
    with connect() as d:
        for y,h in sorted(au['parts'].items()):
            guard(OUT,6<<30)
            target=OUT/y
            prior=ALT/y/'原式复核.json'
            src=FIRST/y/'回读.json'
            check(sha(prior)==h and read(prior)['prior']==sha(src)==first['parts'][y] and
                  sha(ALT/y/'企业价值顺序.parquet')==read(prior)['file'] and sha(FIRST/y/'每日核对.parquet')==read(src)['sha256'],'source')
            if not target.exists():
                if index is None:
                    index,archive=load()
                    check(archive==cfg2['archive'],'raw input')
                with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                    report=review(d,y,cfg,index,Path(tmp))
                    check(sha(SCRIPT)==cfg2['program'],'changed')
                    save_new(Path(tmp)/'回读.json',dict(report,binding=key,prior=h))
                    Path(tmp).rename(target)
                    print(y,report['samples'],report['scope'],flush=True)
            receipt=target/'回读.json'
            row=read(receipt)
            check(row['binding']==key and row['prior']==h and sha(target/'复查.parquet')==row['sha256'] and not row['differences'],'proof')
            check(row['scope']==sum(n for m,e,b,s,n in read(prior)['groups'] if b==2),'outside scope')
            receipts[y]=sha(receipt)
            totals['samples']+=row['samples']
            totals['outliers']+=row['scope']
            for e,state,n in row['stats']:
                groups[e,state]+=n
    check(totals['outliers']==sum(groups.values())==sum(n for m,e,b,s,n in au['groups'] if b==2),'sums')
    print(save_new(OUT/'原文复算.json',dict(binding=key,parts=receipts,counts=dict(totals),
               groups=[[*k,n] for k,n in sorted(groups.items())],eligible=False)),dict(totals))

if __name__=='__main__':
    with external_output_lock(M/'每日基本面原包核对.lock'):
        run()
