"""Audit a complete quarter across two SEC vintages, preserving every version and every vendor row."""
import hashlib,re
from collections import Counter,defaultdict
from datetime import datetime,timezone
from pathlib import Path
from zoneinfo import ZoneInfo
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from form13_rollpositions import OUT as DELTA,OLD,HISTORY,resources,POLICY as BASE,POS
from form13_increment import SCAN,SOURCE2,OUT as INC
from form13_rollforward import POP
from form13_direct import raw_path,DAY
from form13_version_check import numbers,interval,rewind,population
from form13_versions import rebuild,difference
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'季度异动独立验收'/sha(SCRIPT)[:16]/DELTA.parent.name
POLICY=dict(BASE,目标='逐申报原件回读、逐版本复核、全季逐键防遗漏校验。',
 判断规则='先复核旧分片和新增原件。变动管理人移出旧比较后按全版本重建，双向逐键比对含重复次数、数量和金额。时点冲突限制全部同组历史。',
 业务边界='核验的是逐条纳入和原件证据，未证明所有明细能正确配对。申报修订分开，未得出可交易日期。')
def independently(job,receipt):
    path=raw_path(job)
    raw=path.read_bytes()
    cid=job['cik']
    check(hashlib.sha256(raw).hexdigest()==read(receipt)['result']['raw'],'原件')
    a,b=re.findall(br'<XML>\s*(.*?)\s*</XML>',raw,re.S)
    def get(k):
        vals=numbers(a,k)
        check(len(vals)<=1,'字段次数')
        return vals[0] if vals else ''
    def boolean(k):
        return {'1':'Y','true':'Y','0':'N','false':'N','':''}[get(k).lower()]
    def find(pattern):
        s,=re.findall(pattern,raw.split(b'<DOCUMENT>')[0],re.M)
        return s.decode('ascii')
    stamp=find(br'^<ACCEPTANCE-DATETIME>(\d+)')
    filed=find(br'^FILED AS OF DATE:\s*(\d+)')
    acc=find(br'^ACCESSION NUMBER:\s*([\d-]+)')
    dt=datetime.strptime(stamp,'%Y%m%d%H%M%S').replace(tzinfo=ZoneInfo('America/New_York')).astimezone(timezone.utc)
    check(job['accession']==acc and job['form']==get(b'submissionType') and dt==datetime.fromisoformat(job['stamp'])
          and filed==job['filed'].replace('-','') and cid==find(br'^\s*CENTRAL INDEX KEY:\s*(\d{10})'),'编号与时点')
    vals=list(map(int,numbers(b,b'value')))
    count=len(vals)
    check(count==len(numbers(b,b'sshPrnamt')) and count>0,'明细数')
    check(numbers(a,b'reportCalendarOrQuarter')==['09-30-2026'] and
          find(br'^CONFORMED PERIOD OF REPORT:\s*(\d+)')=='20260930','报告期')
    declared=int(get(b'tableEntryTotal'))
    stated=int(get(b'tableValueTotal'))
    amount=sum(vals)
    return dict(id=acc,cik=cid,filed=job['filed'],stamp=dt.isoformat(),form=job['form'],no=int(get(b'amendmentNo') or '0') if get(b'amendmentNo') else None,
       type=get(b'amendmentType'),amend=boolean(b'isAmendment'),confidential=boolean(b'isConfidentialOmitted'),report=get(b'reportType'),
       flags=[k for k,diff in [('DATE',stamp[:8]>filed),('COUNT',count!=declared),('VALUE',amount!=stated)] if diff],
       count=count,declared=declared,value=amount,declared_value=stated,delta=amount-stated,category=interval(count,declared,amount,stated),
       attachment=hashlib.sha256(b).hexdigest(),source=sha(receipt),eligible=False)

def audit():
    guard(OUT,5<<30)
    rows,data,cfg=resources()
    root=DELTA/'全版本'
    report=root/'原件核对.json'
    check(read(DELTA/'范围.json')==cfg and read(report)['binding']==sha(DELTA/'范围.json')
          and all(sha(root/n)==h for n,h in read(report)['files'].items()),'异动原件对照')
    old=read(OLD)
    refs={};files=[]
    for name,h in old['parts'].items():
        folder=POS/name
        receipt=folder/'回读.json'
        check(sha(receipt)==h and read(receipt)['binding']==old['binding'],'批次')
        f=folder/'逐键.parquet'
        refs[str(f)]=read(receipt)['files'][f.name]
        check(sha(f)==refs[str(f)],'历史逐键')
        files.append(str(f))
    vendor=population()['people']
    docs=read(HISTORY)
    additions=set()
    for job in rows:
        a=job['accession']
        x=independently(job,Path(cfg['refs'][a]['file']))
        f=data[a]['facts']
        check((x['count'],x['declared'],x['value'],x['declared_value'],x['type'])==
           (f['actual_rows'],f['stated_rows'],f['actual_value'],f['stated_value'],f['amendment'])
           and x['category']==difference(x['count'],x['declared'],x['delta']),'明细合计')
        if a in docs:check(x==docs[a],'原件变化')
        else:additions.add(a)
        docs[a]=x
    census=read(SCAN/'本期.json')
    filings=[r for r in census if r['form'] in ('13F-HR','13F-HR/A')]
    notices=[r for r in census if r['form'] in ('13F-NT','13F-NT/A')]
    check(len(notices)==1941 and len(filings)+len(notices)==len(census),'通知另计')
    check(set(docs)=={x['accession'] for x in filings} and len(docs)==9037 and len(additions)==39,'全部申报')
    times={};groups=defaultdict(list);xml=defaultdict(list)
    for r in filings:
        a=r['accession']
        x=docs[a]
        check((x['cik'],x['form'],x['filed'])==(r['cik'],r['form'],r['filed']),'申报属性')
        offset=(datetime.fromisoformat(x['stamp'])-datetime.fromisoformat(r['stamp'])).total_seconds()
        if offset:times[a]=offset
        groups[x['cik']].append(x)
        xml[x['attachment']].append(a)
    check(times=={a:t['difference'] for a,t in cfg['times'].items() if t['difference']},'时点问题')
    shared={a for group in xml.values() if len({docs[b]['cik'] for b in group})>1 for a in group}
    impacts=Counter();people=Counter();summary=Counter();chains={}
    for cik,xs in groups.items():
        fwd=rebuild(xs)
        issues,traces=rewind(xs)
        check(fwd['issues']==issues and fwd['history']==traces and fwd['live']==traces[-1]['candidate'],'申报顺序')
        live=fwd['live']
        risks={'VERSION':bool(issues),'TIME_INDEX':any(x['id'] in times for x in xs),
               'OTHER_CIK_XML':any(x['id'] in shared for x in xs),
               'CURRENT_FLAG':any(docs[a]['flags'] for a in live),'ANY_FLAG':any(x['flags'] for x in xs),
               'CONTEXT':any((docs[a]['confidential'],docs[a]['report'])!=('N','13F HOLDINGS REPORT') for a in live)}
        flags=sorted(k for k,v in risks.items() if v)
        if risks['TIME_INDEX']:live=[]
        item=vendor[cik]
        chains[cik]=dict(history=traces,issues=issues,risks=flags,candidate=live,vendor=item,eligible=False)
        n=item['count']
        summary['+'.join(flags) or 'NONE']+=n
        for k in flags:impacts[k]+=n;people[k]+=1
    check(set(chains)=={k for k,v in vendor.items() if v['count']} and sum(summary.values())==2557930,'管理人')
    with connect() as db:
        q=db.execute
        for name,paths in [('previous',files),('delta',str(root/'逐键.parquet')),('original',cfg['files'])]:
            db.read_parquet(paths,hive_partitioning=False).create_view(name)
        q('create temp table removed(investorid varchar primary key)')
        db.executemany('insert into removed values (?)',[(v['id'],) for v in cfg['people'].values()])
        q("""create temp table v as select investorid,ticker,securitytype,
             cast(value as decimal(26,6))*1000000 cash,cast(units as decimal(26,6))*1000 qty
             from original where date=?""",[DAY])
        q("""create temp table result as
           select investorid,ticker,securitytype,vendor_cash,vendor_units,accession_number,diagnostic
             from previous anti join removed using(investorid) where securitytype is not null
           union all select investorid,ticker,securitytype,vendor_cash,vendor_units,accession_number,diagnostic
             from delta where securitytype is not null""")
        q('create temp view v2 as select investorid,ticker,securitytype,vendor_cash,vendor_units from result')
        for a,b in [('v','v2'),('v2','v')]:
            check(q('select count(*) from (select * from '+a+' except all select * from '+b+')').fetchone()==(0,),'全季双向')
        replaced=q('select count(securitytype) from previous semi join removed using(investorid)').fetchone()[0]
        counts=dict(q('select investorid,count(*) from result group by 1').fetchall())
        check(counts=={v['id']:v['count'] for v in vendor.values() if v['count']} and replaced==7687,'替换范围')
        diagnostic=dict(q('select diagnostic,count(*) from result group by 1').fetchall())
        paired=q('select count(accession_number) from result').fetchone()[0]
    def describe(xs):
        return dict(filings=len(xs),lines=sum(x['count'] for x in xs),flagged=sum(bool(x['flags']) for x in xs),
           status=dict(Counter('+'.join(x['flags']) or 'OK' for x in xs)),
           precision=dict(Counter(x['category'] for x in xs)),types=dict(Counter(x['type'] or 'ORIGINAL' for x in xs)))
    stats=dict(period=DAY,notices=len(notices),managers=len(groups),all=describe(list(docs.values())),new=describe([docs[a] for a in sorted(additions)]),
       keys=sum(counts.values()),old_keys=old['counts']['vendor'],replaced=replaced,delta=read(report)['stats']['vendor'],
       paired=paired,diagnostic=diagnostic,unpaired=sum(counts.values())-paired,risks=dict(impacts),cases=dict(people),
       exclusive=dict(summary),time_differences_seconds=times)
    OUT.mkdir(parents=True,exist_ok=True)
    output={'异动申报.json':{a:docs[a] for a in sorted(additions)},'管理人.json':chains,'旧分区引用.json':refs}
    hashes={k:save_new(OUT/k,v) for k,v in output.items()}
    f=OUT/'完整性.json'
    print(f,save_new(f,dict(snapshot=V,version=RULE,plan=sha(PLAN),script=sha(SCRIPT),policy=POLICY,refs=hashes,
       inputs={str(p):sha(p) for p in [OLD,HISTORY,report,SOURCE2,POP,INC/'原件.json',DELTA/'范围.json']},
       stats=stats,eligible=False)),stats)
if __name__=='__main__':
    with external_output_lock(M/'季度异动独立复核.lock'):audit()
