"""Reconstruct SEC timestamps from raw lines independently of the header downloader."""
from collections import Counter,defaultdict
from datetime import datetime,timedelta
import hashlib
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from center import M,V,guard,external_output_lock,check,read,sha
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from fiscal_headers import OUT as HEAD, location,targets,GUIDE
from fiscal_fsds import OUT as FS
from fiscal_replay import OUT as REPLAY

SCRIPT=Path(__file__)
OUT=WORK/'财报接收原件回放'/sha(SCRIPT)[:16]
ZONE=ZoneInfo('America/New_York')
POLICY=dict(GUIDE,目标='独立复查逐件接收时点、季包时间精度及历史决策边界。',
 判断规则='拆解 SGML 行独立解析。先核键，再比较原文在纽约本地时间假设下哪版 UTC 可精确还原。季包单独检验按分舍入，日期冲突保留。',
 业务边界='季包和申报头同属 SEC。按分相容不能证明精确到秒，缺时刻不推断，资料不证实供应商实际可见时刻。',
 容差='头部精确到秒，不放宽。另检验先加三十秒再截到分的可还原数量，不修正原文。',
 独立验收='SGML 字节逐行和分隔符重读，独立测试含半分、夏令时歧义、错登记日、无接收时间和两个相反方向的时间冲突。',
 失败恢复='只读已提交逐件回执及原件，缺失和未取件分别列出。按实际集合摘要保存，新增时重核。')

def minute(t):
    return (t+timedelta(seconds=30)).replace(second=0,microsecond=0)

def local(s):
    x=datetime.fromisoformat(s)
    check(x.tzinfo is not None,'missing timezone')
    return x.astimezone(ZONE).replace(tzinfo=None)

def judge(j,b):
    fields=defaultdict(list)
    for line in b.splitlines():
        if line.startswith(b'<') and b'>' in line:
            key,_,val=line[1:].partition(b'>')
            if key in (b'ACCESSION-NUMBER',b'CIK',b'FILING-DATE',b'TYPE',b'ACCEPTANCE-DATETIME',b'PERIOD'):
                fields[key].append(val.strip().decode('ascii'))
    clocks=fields[b'ACCEPTANCE-DATETIME']
    if fields[b'ACCESSION-NUMBER']!=[j['acc']] or j['cik'] not in fields[b'CIK'] or any(
         fields[b'FILING-DATE']!=[j['filed_'+k].replace('-','')] or fields[b'TYPE']!=[j['form_'+k]] for k in ('old','new')):
        return 'KEY_REVIEW',fields
    if not clocks:
        return 'NO_CLOCK',fields
    if len(clocks)!=1 or not clocks[0].isdecimal() or len(clocks[0])!=14:
        return 'FORMAT_REVIEW',fields
    x=clocks[0]
    v=datetime.fromisoformat(x[:8]+'T'+x[8:])
    if v.replace(tzinfo=ZONE,fold=0).utcoffset()!=v.replace(tzinfo=ZONE,fold=1).utcoffset():
        return 'DST_REVIEW',fields
    choices=[k.upper()+'_NY' for k in ('old','new') if local(j[k])==v]
    return choices[0] if len(choices)==1 else 'TIME_REVIEW',fields

def tests():
    j=dict(acc='a',cik='1',filed_old='2024-01-03',filed_new='2024-01-03',form_old='10-K',form_new='10-K',
           old='2024-01-03T21:00:30Z',new='2024-01-03T16:00:30Z')
    base=b'<ACCESSION-NUMBER>a\n<CIK>1\n<FILING-DATE>20240103\n<TYPE>10-K\n'
    hdr=base+b'<ACCEPTANCE-DATETIME>20240103160030'
    flip=dict(j,old=j['new'],new=j['old'])
    check([judge(item,data)[0] for item,data in [(j,hdr),(flip,hdr),(j,base),(dict(j,cik='2'),hdr),
       (dict(j,filed_new='2024-01-04'),hdr),(j,base+b'<ACCEPTANCE-DATETIME>20241103013000')]]==
        ['OLD_NY','NEW_NY','NO_CLOCK','KEY_REVIEW','KEY_REVIEW','DST_REVIEW'],'clock controls')
    check(minute(local(j['old'])).minute==1 and minute(local(j['old']).replace(second=29)).minute==0,'minute')

def run():
    guard(OUT)
    tests()
    OUT.mkdir(parents=True,exist_ok=True)
    manifest=HEAD/'任务.json'
    check(read(manifest)==targets(),'cohort')
    key=sha(manifest)
    receipts=FS/'逐键/回读.json'
    table=receipts.parent/'时点对照.parquet'
    report=REPLAY/'财报时点回查.json'
    check(sha(table)==read(receipts)['table'] and sha(FS/'版本.json')==read(receipts)['manifest'] and
         read(FS/'版本.json')['scope']==key and read(report)['scope']==sha(REPLAY/'范围.json'),'binding')
    rule=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,
        scope=key,review=sha(report),quarterly=sha(receipts)))
    with connect() as db:
        quarters={(c,a):(accepted,filed,category) for c,a,accepted,filed,category in db.execute(
          'select cik,acc,accepted,fsds_filed,category from read_parquet(?)',[str(table)]).fetchall()}
    counts=Counter()
    rollup=Counter()
    results={}
    raw={}
    missing=[]
    unavailable={}
    expected=read(manifest)['jobs']
    check(len(quarters)==len(expected),'quarter scope')
    for j in expected:
        k=j['cik']+'-'+j['acc']
        item=HEAD/'逐件'/(k+'.json')
        absent=HEAD/(k+'-404.json')
        accepted,filed,category=quarters[j['cik'],j['acc']]
        if accepted:
            x=datetime.fromisoformat(accepted)
            rollup['fsds']+=1
            rollup['day_conflict']+=filed!=j['filed_old'].replace('-','')
            for version in ('old','new'):
                v=local(j[version])
                rollup[version+'_second']+=x==v
                rollup[version+'_rounded']+=x==minute(v)
        if not item.exists():
            if absent.exists():
                check(read(absent)['task']==j and read(absent)['manifest']==key and read(absent)['status']==404,'absence')
                unavailable[k]=sha(absent)
            else:
                missing.append(k)
            continue
        path,meta,url=location(j)
        doc=read(item)
        data=path.read_bytes()
        m=read(meta)
        check(doc['task']==j and doc['manifest']==key and doc['metadata']==sha(meta) and m['url']==url and m['status']==200
            and len(data)==m['bytes'] and doc['file']==m['sha256']==hashlib.sha256(data).hexdigest(),'original')
        status,fields=judge(j,data)
        check(status==doc['status'] and fields[b'ACCEPTANCE-DATETIME']==doc['acceptance']
             and fields[b'FILING-DATE']==doc['days'] and fields[b'PERIOD']==doc['periods'] and not doc['eligible'],'header')
        results[k]=sha(item)
        counts[status]+=1
        if accepted and status in ('OLD_NY','NEW_NY'):
            rollup['headers_with_fsds']+=1
            rollup['headers_rounded']+=minute(local(j[status[:3].lower()]))==datetime.fromisoformat(accepted)
        raw[k]=dict(state=status,clock=doc['acceptance'],periods=doc['periods'],quarter=category)
    crossing=[]
    for row in read(report)['crossings']:
        name=row['cik']+'-'+row['accession']
        data=raw.get(name)
        state=data['state'] if data else 'UNRESOLVED'
        direction=None
        if state in ('OLD_NY','NEW_NY') and data['periods']==[row['reported'].replace('-','')]:
            direction=row[state[:3].lower()+'_in']
        crossing.append(dict(key=name,state=state,before_cutoff=direction,used=row['utilized'],after_model=row['later_model'],
                        evidence=sha(report),eligible=False))
    check(sum(counts.values())+len(missing)+len(unavailable)==len(expected),'coverage')
    out=dict(rule=rule,counts=dict(counts),fsds=dict(rollup),covered=len(results),expected=len(expected),crossing=crossing,
             records=results,awaiting=missing,unavailable=unavailable,eligible=False)
    tag=hashlib.sha256(json.dumps(out,sort_keys=True).encode()).hexdigest()[:16]
    result=OUT/('回放-'+tag+'.json')
    print(result,save_new(result,out),dict(counts),dict(rollup),Counter((e['before_cutoff'],e['used'],e['after_model']) for e in crossing))

if __name__=='__main__':
    with external_output_lock(M/'财报原件回放.lock'):
        run()
