"""Q16. Read the exact SEC submission sizes from the frozen index before further retrieval."""
from collections import Counter,defaultdict
from pathlib import Path
import sys,zipfile,json
from center import M,V,guard,sha,read,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from form13_direct import OUT as DIRECT,DAY,raw_path
from form13_times import archive,verify_package,OUT as ORIGIN
from form13_availability import filings,SUPPLEMENT
from form13_positions import source,POLICY as BASE
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'持仓申报文件长度'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='原件取件前对照全部目标与 SEC 离线索引长度，识别旧取件程序不适用的文件。',
 输入='冻结申报目标、SEC 离线包、补查的七份管理人索引和已收原件。',
 输出='每份文件的真实索引位置、声明字节数、读取上限冲突、已取与未取状态。异常不能按时间问题分类。',
 判断规则='索引的 size 逐件核对。原程序要求大于 2000 且小于 30000000 字节。大件应按源件声明和实际响应另查。',
 容差='原件和索引长度零容差。仅索引长度不能替代文件完整性或业务验收。',
 失败恢复='不改原件和失败记录。原件进度在读取开始时冻结，不纳入尚未完成写入的对象。按内容另存。',
 独立验收='按索引成员与原始序号回读，核申报号、主体、日期、表类、时刻，并逐件核已收原件的文件长度和摘要。')
def job(j):return j['cik']+'-'+j['accession']
def catalog():
    target=DIRECT/'申报目标.json'
    tasks=read(target)['tasks']
    guard(OUT,2<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    entry=OUT/'索引长度.json'
    binding=sha(target)
    if entry.exists():
        a=read(entry)
        check(a['manifest']==binding and a['program']==sha(SCRIPT) and a['plan']==sha(PLAN) and
            a['archive']==verify_package()['digest'] and set(a['items'])=={job(j) for j in tasks},'previous scope')
        for p,h in a['supplements'].items():check(sha(Path(p))==h,'supplement changed')
        return entry
    with connect() as d:
        sec=filings(d)
        scope=d.execute("""select member,ordinal,cik,accessionNumber,origin from sec where reportDate=?
            and form in ('13F-HR','13F-HR/A')""",[DAY]).fetchall()
    grouped=defaultdict(list)
    expected={job(j):j for j in tasks}
    check(len(scope)==len(expected)==len(tasks),'number')
    for name,ordinal,cik,acc,origin in scope:
        check(expected[cik+'-'+acc]['source']==origin,'origin')
        grouped[origin,name].append((int(ordinal),expected[cik+'-'+acc]))
    items={}
    extra={}
    with zipfile.ZipFile(archive) as z:
        for mode,name in sorted(grouped):
            if mode=='ARCHIVE':
                data=json.loads(z.read(name))
            else:
                check(mode=='SUPPLEMENT','kind')
                p=SUPPLEMENT/name
                data=read(p)
                extra[str(p)]=sha(p)
            obj=data['filings']['recent'] if 'filings' in data else data
            for i,j in grouped[mode,name]:
                check(name.startswith('CIK'+j['cik']) and obj['reportDate'][i]==DAY and
                     all(obj[c][i]==j[k] for c,k in [('accessionNumber','accession'),('filingDate','filed'),
                        ('form','form'),('acceptanceDateTime','stamp')]),'index row')
                size=obj['size'][i]
                check(type(size)==int and size>0,'invalid size')
                items[job(j)]=dict(member=name,ordinal=i,bytes=size,range='SMALL' if size<=2000 else
                    ('LARGE' if size>=30000000 else 'NORMAL'))
    check(set(expected)==set(items),'complete')
    save_new(entry,dict(snapshot=V,version=RULE,plan=sha(PLAN),manifest=binding,program=sha(SCRIPT),policy=POLICY,
          archive=read(ORIGIN/'范围.json')['source']['digest'],scope=sec,items=items,supplements=extra))
    return entry

def assess():
    entry=catalog()
    frozen=read(entry)
    items=frozen['items']
    completed={p.stem:p for p in (DIRECT/'逐件').glob('*.json')}
    states=Counter()
    anomalies={}
    proofs={}
    rows=read(DIRECT/'申报目标.json')['tasks']
    check(set(completed)<=set(items),'different scope')
    for j in rows:
        key=job(j)
        size=items[key]['bytes']
        state='NOT_READ'
        actual=None
        if key in completed:
            r=read(completed[key])
            path=raw_path(j)
            check(r['job']==j and r['result']['raw']==sha(path) and r['manifest']==frozen['manifest'],'raw hash')
            actual=path.stat().st_size
            state='EXACT' if actual==size else 'REVIEW_SIZE'
            proofs[key]=sha(completed[key])
        states[state]+=1
        if items[key]['range']!='NORMAL' or state=='REVIEW_SIZE':anomalies[key]=[state,size,actual]
    check(len(rows)==sum(states.values()),'total')
    import hashlib
    uid=hashlib.sha256(json.dumps(proofs,sort_keys=True).encode()).hexdigest()[:16]
    p=OUT/('实际长度-'+uid+'.json')
    h=save_new(p,dict(index=sha(entry),states=dict(states),anomalies=anomalies,proofs=proofs,eligible=False))
    print(p,h,dict(states),len(anomalies),list(anomalies.items())[:5])

if __name__=='__main__':
    with external_output_lock(M/'持仓申报长度.lock'):assess()
