"""Independent byte and observation-map replay of all reported security days."""
import argparse
import csv
from collections import Counter
from decimal import Decimal
from itertools import chain
from pathlib import Path

from center import M,V,check,guard,read,sha,external_output_lock
from governance import PLAN,WORK,RULE
from evidence import save_new,acquisition
from event_history_check import load_index
from event_tape import ROOT,HEAD
from daily_tape_rows import OUT as INPUT, POLICY as BASE, SCRIPT as BUILD
from transfer_tape import OUT as QUEUE
from kibot_reference import BRANCH,LEDGER,inventory
from quote_check import raw_origin
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'监管日报全行复核'/sha(SCRIPT)[:16]/sha(BUILD)[:16]
POLICY=dict(BASE,目标='以独立的行解析、原始 ZIP 日期索引和零量标志逐条重建，再比对整段全部结果。',
     输入='原件行、Kibot 原始日线、三表 ZIP 键级记录、两表原始十进制审计标志。独立于 SQL 关联和数值判零。',
     失败恢复='先核实所选段。任何原始键、成交数量、零量标志、缺失键、分组或摘要不符都停止本段签发。')
def amount(text):
    x=Decimal(text)
    check(x.is_finite() and x>=0 and x.as_tuple().exponent>=-12,'原始数量')
    return x

def reference(days):
    # Build the requested date/symbol map directly from the raw daily CSV, without the SQL view.
    files=inventory()['raw']
    index={s[5:7]+'/'+s[8:]+'/'+s[:4]:s for s in days}
    by_day={s:{} for s in days}
    for symbol,v in files.items():
        f=BRANCH/'raw/kibot/raw'/(symbol+'.csv')
        check(sha(f)==v['sha256'],'未复权日线')
        count=0
        with f.open(encoding='utf-8-sig',newline='') as stream:
            for row in csv.reader(stream,strict=True):
                count+=1
                if row[0] not in index:continue
                bucket=by_day[index[row[0]]]
                check(len(row)==6 and symbol not in bucket,'日线键')
                bucket[symbol]=row[-1]
        check(v['rows']==count,'日线总数')
    return by_day

def regulatory(path,day,feed):
    data=path.read_bytes().splitlines()
    check(data[0].decode('ascii').split('|')==HEAD and int(data[-1])==len(data)-2,'头尾')
    pool={}
    stamp=day.replace('-','').encode()
    for line in data[1:-1]:
        dt,t,s,e,v,m=line.split(b'|')
        check(dt==stamp and t and t not in pool and m and (m==b'O')==(feed=='FORF'),'报送单日键')
        pool[t]=v
    return sorted(pool.items())

def classification(x,k):
    if k is None:return 'NO_BAR'
    z=amount(k)
    return 'ZERO_BAR' if z==0 else 'BELOW_REPORTED' if z<x else 'AT_LEAST_REPORTED'

def verdict(exists,zero):
    check(exists or not zero,'零量未收录')
    return 'NONE' if not exists else 'ZERO' if zero else 'POS'

def tests():
    samples=[('0','0','ZERO_BAR'),('10',None,'NO_BAR'),('0.001','0.000999','BELOW_REPORTED'),
             ('0.001','0.001','AT_LEAST_REPORTED'),('1867','1400','BELOW_REPORTED')]
    check(all(classification(amount(t),v)==label for t,v,label in samples),'数量反例')
    check([verdict(False,False),verdict(True,True),verdict(True,False)]==['NONE','ZERO','POS'],'行与量')
    try:verdict(False,True)
    except ValueError:pass
    else:raise ValueError('缺行不能当零量')
    return len(samples)+4

def run(n):
    dst=OUT/str(n)
    guard(dst,3<<30)
    root=INPUT/str(n)
    p=root/'回查.json'
    source=read(p)
    cfg=read(root/'范围.json')
    data=root/'逐键.parquet'
    check(source['binding']==sha(root/'范围.json') and cfg['version']==RULE and cfg['snapshot']==V and
        cfg['program']==sha(BUILD) and cfg['plan']==sha(PLAN) and cfg['ledger']==sha(LEDGER)
        and cfg['policy']==BASE and sha(data)==source['file'] and cfg['batch']==n,'来源绑定')
    qfile=QUEUE/'任务.json'
    batch=QUEUE/f'分段{n}.json'
    tasks=read(qfile)['queue']
    targets=sorted(k for k,v in tasks.items() if v['batch']==n)
    index=read(batch)
    check(sha(qfile)==cfg['queue']==index['binding'] and sha(batch)==cfg['source'] and
        targets==sorted(index['items']) and len(targets)==source['files'],'分段键')
    days={v[:10] for v in targets}
    lookups,calendar,receipt=load_index()
    maps={table:{k:int(v,16) for k,v in rows.items()} for table,rows in lookups.items()}
    offsets={d:calendar.index(d) for d in days}
    krows=reference(days)
    groups=Counter()
    controls=tests()
    checks={}
    zeros={}
    proof=acquisition()['tables']
    with connect() as db:
        for table in ('stocks','funds'):
            rec,flags,audit,conf=raw_origin(table,proof)
            checks[table]=sha(rec)
            files=[str(flags[y]) for y in sorted({d[:4] for d in days})]
            zeros[table]=set(db.execute("""select date,ticker from read_parquet(?,hive_partitioning=false)
                             where flags&16<>0""",[files]).fetchall())
        cursor=db.execute("select * from read_parquet(?) order by d,feed,symbol",[str(data)])
        stream=chain.from_iterable(iter(lambda:cursor.fetchmany(8192),[]))
        actual=[]
        for key in targets:
            d,feed=key[:10],key[10:]
            f=ROOT/(feed+'shvol'+d.replace('-','')+'.txt')
            daily=QUEUE/'逐日'/(key+'.json')
            record=read(daily)
            check(sha(daily)==index['items'][key] and record['binding']==sha(qfile) and
                record['meta']['source']['sha256']==sha(f) and record['meta']['meta']==sha(f.with_suffix('.json')),'日文件')
            rows=regulatory(f,d,feed)
            actual.append([str(f),d,feed,len(rows)])
            kmap=krows[d]
            bit=offsets[d]
            for raw,val in rows:
                t=raw.decode('ascii')
                v=val.decode('ascii')
                x=amount(v)
                s=verdict(bool((maps['stocks'].get(t,0)>>bit)&1),(d,t) in zeros['stocks'])
                g=verdict(bool((maps['funds'].get(t,0)>>bit)&1),(d,t) in zeros['funds'])
                a=bool((maps['daily'].get(t,0)>>bit)&1)
                k=kmap.get(t)
                expected=(d,feed,t,v,s,g,a,k)
                if next(stream,None)!=expected:raise ValueError('逐键不符 '+key+' '+t)
                groups[feed,s,g,a,x>0,classification(x,k)]+=1
        check(next(stream,None) is None and sorted(actual)==sorted(cfg['files']),'额外记录或漏日')
    check(sum(groups.values())==source['rows'] and sorted([*k,v] for k,v in groups.items())==sorted(source['groups']),'分类总数')
    check(source['file']==sha(data) and sha(BUILD)==cfg['program'],'程序或数据变化')
    dst.mkdir(parents=True,exist_ok=True)
    result=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,
            files=len(actual),rows=sum(groups.values()),queue=sha(qfile),batch=n,source=sha(p),
            raw_index=receipt,flag_index=checks,tests=controls,groups=source['groups'],eligible=False)
    path=dst/'独立核对.json'
    print(n,path,save_new(path,result),source['rows'],flush=True)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('batch',type=int,choices=range(1,5))
    with external_output_lock(M/'监管日报全行独立复核.lock'):run(parser.parse_args().batch)
