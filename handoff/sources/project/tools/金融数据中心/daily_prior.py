"""Reconstruct historical accession candidates from frozen SEC submissions and quarterly extracts."""
from collections import defaultdict, Counter
from pathlib import Path
import json
import re
import zipfile

from center import M,V,check,read,sha,guard,external_output_lock
from evidence import save_new
from governance import PLAN,RULE,WORK
from daily_late import OUT as LATE, POLICY as PRIOR
from fiscal_link import SUP,SELECT
from fiscal_numeric import OUT as NUM
from sec_snapshot import PACKAGE,RECEIPT
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'较早申报候选'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='找出两版完整申报目录与财报季度来源中可能更早的申报。按原表、修订、共同主体及报告期分别核对。',
    范围='逐份回溯所有 AFTER_DAY 所涉申报号、同主体同月末及原登记日的定期申报。保留相同月的不同实际期末。',
    输入='冻结的时点调查、两版 SEC submissions 全包、财务数据集季包及原行定位。',
    输出='申报号、表单、主体、登记日、报告期和接收时间，保留逐行定位、同月异日、修订及未发现候选。',
    判断规则='同一主体、相同表单、完全相同报告期的不同申报号且登记日不晚于原登记日记入线索。共同申报和月末差异分开。',
    核验依据='原始 ZIP 字节与 CRC、旧新两包的分片及原行、财务季包的文件及原行。季度表可能只到分钟，禁止据此还原秒。',
    业务边界='SEC 不同归档均属同源。早期报告期证据不说明供应商何时接收，也不能确认字段值、资产身份及上市资格。',
    独立验收='逐包按 CIK 检查历史文件、列数、主表和版本，季包全量表行数核对，后续从 ZIP 重读候选并与日索引比较。',
    完成条件='每个调查键均保留全部定位及状态。更早申报需要核对日索引与原件，未证实前限制使用。')
FIELDS=['accessionNumber','form','reportDate','filingDate','acceptanceDateTime','primaryDocument']
def setup():
    src=LATE/'范围.json'
    jobs=read(src)
    check(jobs['program']==sha(SCRIPT.with_name('daily_late.py')) and jobs['plan']==sha(PLAN) and
          jobs['snapshot']==V and jobs['version']==RULE and len(POLICY)==16,'scope')
    old=SUP/'原包/范围.json'
    new=SUP/'新包/范围.json'
    ref=read(old)['reference']
    check(read(new)['archive']==sha(RECEIPT) and read(new)['reference']==ref and read(RECEIPT)['path']==str(PACKAGE),'versions')
    packages={'original':ref['path'],'recent':str(PACKAGE)}
    checks={packages['original']:ref['digest'],str(PACKAGE):read(RECEIPT)['digest']}
    check(len(checks)==2 and all(sha(Path(p))==h for p,h in checks.items()),'SEC ZIP')
    quantities=NUM/'金额原件.json'
    record=read(quantities)
    check(record['binding']==sha(NUM/'范围.json') and read(NUM/'范围.json')['plan']==sha(PLAN),'quarter binding')
    files={}
    for q,h in record['parts'].items():
        folder=NUM/q[:-4]
        loc=folder/'回读.json'
        data=folder/'filers.parquet'
        info=read(loc)
        check(sha(loc)==h and info['binding']==record['binding'] and info['package']==q
              and sha(data)==info['files'][data.name],'filers')
        files[str(data)]=info['files'][data.name]
    return jobs['jobs'],dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,
        references={str(p):sha(p) for p in [src,old,new,RECEIPT,quantities,NUM/'范围.json']},
        inputs=checks,packages=packages,filers=files,expected=record['counts']['filings'],forms=sorted(SELECT))

def wanted(j,acc,form,day,period):
    return j['acc']==acc or (form in SELECT and (day==j['day_key'] or period[:7]==j['period_end'][:7]))

def submissions(source,by_cik):
    records=defaultdict(list)
    parts={}
    with zipfile.ZipFile(source) as z:
        grouped=defaultdict(set)
        for member in z.infolist():
            if member.filename[3:13] in by_cik and member.filename.startswith('CIK'):
                k=member.filename[3:13]
                check(member.filename not in grouped[k],'ambiguous member')
                grouped[k].add(member.filename)
        for k,rows in by_cik.items():
            name='CIK'+k+'.json'
            if not grouped[k]:
                parts[k]=dict(state='NO_ARCHIVE_ENTRY')
                continue
            check(name in grouped[k],'master')
            obj=json.loads(z.read(name))
            check(int(obj['cik'])==int(k),'identity')
            history={f['name']:f['filingCount'] for f in obj['filings']['files']}
            missing=sorted(set(history)-grouped[k])
            entry=dict(state='ARCHIVE_GAP' if missing else 'LISTED',missing=missing,
                       extras=sorted(grouped[k]-{name}-set(history)),members={})
            parts[k]=entry
            for member in sorted(grouped[k]):
                data=obj['filings']['recent'] if member==name else json.loads(z.read(member))
                n=len(data['form'])
                check(all(len(data[field])==n for field in FIELDS),'column length')
                entry['members'][member]=[z.getinfo(member).CRC,n,history.get(member)]
                if member in history and history[member]!=n:
                    entry['state']='COUNT_REVIEW'
                for pos,(acc,form,end,day,ts,doc) in enumerate(zip(*(data[c] for c in FIELDS))):
                    for j in rows:
                        if wanted(j,acc,form,day,end):
                            records[j['acc']].append(dict(acc=acc,form=form,period=end,filed=day,
                                accepted=ts,document=doc,member=member,ordinal=pos,role='INDEX'))
    return dict(issuers=parts,items=dict(records))

def compact(v):
    return v[:4]+'-'+v[4:6]+'-'+v[6:8] if re.fullmatch('[0-9]{8}',v) else v

def quarterly(cfg,by_cik):
    output=defaultdict(list)
    with connect() as d:
        d.read_parquet(list(cfg['filers']),hive_partitioning=False,filename=True).create_view('s')
        check(d.execute('select count(*),count(distinct adsh) from s').fetchone()==(cfg['expected'],)*2,'SUB population')
        d.execute("create temp table targets(c varchar primary key)")
        d.executemany("insert into targets values (?)",[(str(int(k)),) for k in by_cik])
        c=d.execute("""with expanded as (select *,cik as candidate,'PRIMARY' as part from s
            union all select *,unnest(string_split(trim(aciks),' ')) as candidate,'COFILER' as part
            from s where coalesce(trim(aciks),'')<>'')
            select candidate,part,adsh,form,period,filed,accepted,filename,sub_line,cik,aciks,nciks
            from expanded join targets t on candidate=t.c order by candidate,adsh,part,filename,sub_line""")
        for candidate,role,acc,form,p,f,ts,name,line,cik,other,n in c.fetchall():
            k=candidate.zfill(10)
            day,end=compact(f),compact(p)
            for j in by_cik[k]:
                if wanted(j,acc,form,day,end):
                    output[j['acc']].append(dict(acc=acc,form=form,period=end,filed=day,accepted=ts,
                        quarter=Path(name).parent.name,line=line,role=role,main=cik,others=other,parties=n))
    return dict(output)

def earlier(j,r):
    return r['acc']!=j['acc'] and r['period']==j['period_end'] and r['form']==j['form'] and bool(r['filed']) and \
            r['filed']<=j['day_key'] and r['role']!='COFILER'

def run():
    guard(OUT,3<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    jobs,cfg=setup()
    binding=save_new(OUT/'范围.json',cfg)
    mapping=defaultdict(list)
    check(len(set(j['acc'] for j in jobs))==len(jobs),'acc unique for frozen set')
    for j in jobs:
        mapping[j['cik']].append(j)
    links={}
    locators={}
    for label in ['original','recent','quarterly']:
        file=OUT/(label+'.json')
        if not file.exists():
            body=(dict(items=quarterly(cfg,mapping)) if label=='quarterly' else
                  submissions(cfg['packages'][label],mapping))
            check(sha(SCRIPT)==cfg['program'],'program drift')
            save_new(file,dict(binding=binding,**body))
        ref=read(file)
        check(ref['binding']==binding,'incorrect cache')
        links[label]=sha(file)
        locators[label]=ref['items']
    rows={}
    counts=Counter()
    for j in jobs:
        acc=j['acc']
        row={k:s.get(acc,[]) for k,s in locators.items()}
        matches=[r for r in row['recent'] if r['acc']==acc]
        check(any((r['form'],r['filed'],r['period'],r['accepted'])==
            (j['form'],j['day_key'],j['period_end'],j['indexed_utc']) for r in matches),'primary receipt')
        early={name:sorted({r['acc'] for r in values if earlier(j,r)}) for name,values in row.items()}
        ids=sorted({x for v in early.values() for x in v})
        rows[acc]=dict(cik=j['cik'],by_source=early,ids=ids,eligible=False)
        counts.update(total=1,earlier_candidates=int(bool(ids)),observations=len(j['observations']) if ids else 0,
                      study=j['research'] if ids else 0)
    file=OUT/'前版定位.json'
    print(save_new(file,dict(binding=binding,files=links,items=rows,counts=dict(counts),eligible=False)),
          dict(counts),Counter(k for v in rows.values() for k,l in v['by_source'].items() if l))

if __name__=='__main__':
    with external_output_lock(M/'较早申报定位.lock'):
        run()
