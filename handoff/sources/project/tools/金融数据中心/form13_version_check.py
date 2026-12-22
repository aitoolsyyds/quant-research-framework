"""Independent receipt replay and original ZIP manager-to-position impact, no release."""
import csv,hashlib,io,re,sys,zipfile
from collections import Counter,defaultdict
from datetime import datetime,timezone
from pathlib import Path
from zoneinfo import ZoneInfo
from urllib.parse import parse_qs,urlsplit
from center import M,V,sha,guard,read,check,external_output_lock
from evidence import save_new,acquisition
from governance import WORK,RULE,PLAN,SNAP
from form13_versions import OUT as REVISIONS,POLICY as BASE
from form13_direct import DAY,OUT as DIRECT,raw_path
from form13_overlaps import OUT as MULTI
SCRIPT=Path(__file__)
OUT=WORK/'持仓申报版本独立验收'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='独立回查申报类型、编号、前后顺序、影响范围及明细精度。保留冲突的原始数和已被随后版本取代的证据。',
    输入='SEC 原件字节、当前管理人整个季度的版本集合、原始证券主档和持仓压缩包。',
    判断规则='不依赖逐键库的金额合计。按所有版本逐个截点反向寻找最近完整重报，保留后续增报。逐行金额闭区间求交。跨管理人只核表体相同，不拼接。',
    输出='可复查的每批关联数、冲突、管理人和受影响持仓分母。未覆盖和未批准分开。',
    独立验收='比较原 ZIP 内每个管理人和覆盖范围，三种伪造边界需被拒绝，检查倒序重报、序号和相同附件。')
def population():
    meta=read(SNAP)
    binding=acquisition()['tables']
    refs={t:binding[t]['sha256'] for t in ('tickers','holdings')}
    p=OUT/'申报分母.json'
    if p.exists():
        r=read(p)
        check(r['refs']==refs and r['quarter']==DAY and r['snapshot']==V and r['code']==sha(SCRIPT) and
              all(sha(Path(meta[t]['path']))==h for t,h in refs.items()),'源包变化')
        check(r['proof']==fingerprint(r['people']),'人数')
        return r
    people={}
    identifiers={}
    totals=Counter()
    for t in refs:
        path=Path(meta[t]['path'])
        check(sha(path)==refs[t],'源件')
        with zipfile.ZipFile(path) as z,z.open(t+'.csv') as stream:
            lines=csv.reader(io.TextIOWrapper(stream,encoding='utf-8-sig',newline=''),strict=True)
            head=next(lines)
            check(head==meta[t]['fields'],'表头')
            if t=='tickers':
                for values in lines:
                    if values[0]!='holdings_investor':continue
                    x=dict(zip(head,values))
                    (cik,)=parse_qs(urlsplit(x['secfilings']).query)['CIK']
                    check(re.fullmatch(r'\d{10}',cik) and x['ticker'] not in identifiers and cik not in people,'管理人')
                    identifiers[x['ticker']]=cik
                    people[cik]=dict(id=x['ticker'],count=0)
            else:
                for ticker,manager,typ,day,value,units in lines:
                    if day==DAY:
                        people[identifiers[manager]]['count']+=1
                        totals[typ]+=1
    result=dict(code=sha(SCRIPT),snapshot=V,refs=refs,quarter=DAY,people=people,proof=fingerprint(people),types=totals,eligible=False)
    save_new(p,result)
    return result
def fingerprint(people):
    return hashlib.sha256('\n'.join(f"{k}:{v['id']}:{v['count']}" for k,v in sorted(people.items())).encode()).hexdigest()
def numbers(b,tag):
    q=br'(?:[\w.-]+:)?'+tag
    return [x.strip().decode('ascii') for x in re.findall(b'<'+q+b'>([^<]*)</'+q+b'>',b)]
def interval(n,m,total,declared):
    if n!=m:return 'COUNT_ONLY' if total==declared else 'COUNT_AND_VALUE'
    if total==declared:return 'EQUAL'
    left=max(total*2-n,declared*2-1)
    right=min(total*2+n,declared*2+1)
    return 'INSIDE' if left<right else 'BOUNDARY' if left==right else 'OUTSIDE'
def independently(job):
    path=raw_path(job)
    raw=path.read_bytes()
    cid=job['cik']
    receipt=DIRECT/'逐件'/(cid+'-'+job['accession']+'.json')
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
    declared=int(get(b'tableEntryTotal'))
    stated=int(get(b'tableValueTotal'))
    amount=sum(vals)
    return dict(id=acc,cik=cid,filed=job['filed'],stamp=dt.isoformat(),form=job['form'],no=int(get(b'amendmentNo') or '0') if get(b'amendmentNo') else None,
       type=get(b'amendmentType'),amend=boolean(b'isAmendment'),confidential=boolean(b'isConfidentialOmitted'),report=get(b'reportType'),
       flags=[k for k,diff in [('DATE',stamp[:8]>filed),('COUNT',count!=declared),('VALUE',amount!=stated)] if diff],
       count=count,declared=declared,value=amount,declared_value=stated,delta=amount-stated,category=interval(count,declared,amount,stated),
       attachment=hashlib.sha256(b).hexdigest(),source=sha(receipt),eligible=False)
def rewind(items):
    base=[x for x in items if x['form']=='13F-HR']
    amendments=[x for x in items if x['form']=='13F-HR/A']
    reasons=set()
    if len(base)!=1:reasons.add('BASE_COUNT')
    if any(x['no'] is not None or x['amend']=='Y' or x['type'] for x in base):reasons.add('BASE_ATTRIBUTES')
    if any(x['amend']!='Y' or x['type'] not in ['RESTATEMENT','NEW HOLDINGS'] for x in amendments):reasons.add('AMEND_ATTRIBUTES')
    if any('DATE' in x['flags'] for x in items):reasons.add('EARLY_DATED')
    if len({x['stamp'] for x in items})!=len(items):reasons.add('TIME_TIE')
    order=sorted(items,key=lambda x:(datetime.fromisoformat(x['stamp']),x['id']))
    if order[0] not in base or any(x in amendments and i!=x['no'] for i,x in enumerate(order)):reasons.add('ORDER')
    histories=[]
    for i,r in enumerate(order):
        wanted=[]
        if not reasons:
            for prev in reversed(order[:i+1]):
                wanted.insert(0,prev['id'])
                if prev['type']!='NEW HOLDINGS':break
        histories.append(dict(accepted=r['stamp'],filing=r['id'],candidate=wanted))
    return sorted(reasons),histories
def run(tag):
    check(re.fullmatch('[a-f0-9]{16}',tag),'批号')
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    folder=REVISIONS/tag
    record=folder/'影响.json'
    ref=read(record)
    cfg=read(folder/'范围.json')
    check(cfg['script']==sha(SCRIPT.with_name('form13_versions.py')) and cfg['plan']==sha(PLAN) and cfg['snapshot']==V and cfg['version']==RULE
       and cfg['check']==sha(MULTI/('复核-'+tag+'.json')) and cfg['original']==sha(DIRECT/'申报目标.json')
       and all(sha(folder/n)==h for n,h in ref['refs'].items()) and not ref['eligible'],'输入核验')
    filings=read(folder/'申报.json')
    managers=read(folder/'版本.json')
    pop=population()
    jobs=read(DIRECT/'申报目标.json')['tasks']
    groups=defaultdict(list);dups=defaultdict(list)
    for j in jobs:
        if j['cik'] not in managers:continue
        x=independently(j)
        check(x==filings[j['accession']],j['accession'])
        groups[j['cik']].append(x)
        dups[x['attachment']].append(x['id'])
    check(set(groups)==set(managers) and sum(map(len,groups.values()))==len(filings),'分母')
    doubles={h:sorted(ids) for h,ids in dups.items() if len(ids)>1}
    check(doubles==read(folder/'附件重用.json'),'重复比较')
    other={k for group in doubles.values() if len({filings[a]['cik'] for a in group})>1 for k in group}
    impacts=Counter();people=Counter();changes=Counter();riskset=Counter()
    for cik,items in groups.items():
        z=managers[cik]
        reasons,hist=rewind(items)
        live=hist[-1]['candidate']
        expected=pop['people'].get(cik)
        if expected and not expected['count']:expected=None
        check(z['issues']==reasons and z['history']==hist and z['live']==live and expected==z['vendor'] and not z['eligible'],cik)
        risks={'VERSION':bool(reasons),'OTHER_CIK_XML':any(x['id'] in other for x in items),
               'CURRENT_FLAG':any(filings[a]['flags'] for a in live),'ANY_FLAG':any(x['flags'] for x in items),
               'CONTEXT':any((filings[a]['confidential'],filings[a]['report'])!=('N','13F HOLDINGS REPORT') for a in live)}
        check(set(k for k,v in risks.items() if v)==set(z['risks']),'风险')
        n=expected['count'] if expected else 0
        riskset['+'.join(sorted(z['risks'])) or 'NONE']+=n
        for key in z['risks']:impacts[key]+=n;people[key]+=1
        if not reasons and len(items)>1:
            changes['amended']+=1
            if any(x['id'] not in live and x['flags'] for x in items):changes['prior_flag']+=1
            if len(live)>1:changes['supplemented']+=1
    s=ref['stats']
    check(all(v==dict(managers=people[k],vendor_keys=impacts[k]) for k,v in s['risks'].items()) and sum(riskset.values())==s['vendor']
          and s['freq']==Counter(x['category'] for x in filings.values()) and s['unselected']==people['VERSION']
          and s['records']==sum(x['count'] for x in filings.values()) and s['filings']==len(filings) and s['managers']==len(managers),'独立汇总')
    check(interval(2,2,10,12)=='OUTSIDE' and interval(1,1,4,3)=='BOUNDARY' and interval(9,9,8,9)=='INSIDE','界限反例')
    total=sum(pop['types'].values())
    summary=dict(vendor_all=total,vendor_accounted=sum(riskset.values()),uncovered=total-sum(riskset.values()),version_checks=changes,
        impacts=riskset,identical_nonzero=sum(filings[a]['value']>0 for a in other),identical_zero=sum(filings[a]['value']==0 for a in other),
        anomaly_counts=Counter((x['form']+'|'+x['type']) for x in filings.values() if x['flags']))
    check(summary['uncovered']>=0,'范围')
    out=OUT/('复核-'+tag+'.json')
    print(out,save_new(out,dict(plan=sha(PLAN),rule=RULE,script=sha(SCRIPT),snapshot=V,policy=POLICY,cohort=tag,
        proof=sha(record),source=sha(OUT/'申报分母.json'),summary=summary,eligible=False)),summary)
if __name__=='__main__':
    with external_output_lock(M/'持仓重建验收.lock'):run(*sys.argv[1:])
