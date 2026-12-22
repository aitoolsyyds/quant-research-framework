"""Reconcile SEC bulk vintages with indexed filings and original Nasdaq removal documents."""
import json,zipfile,re,hashlib
from collections import Counter,defaultdict
from datetime import date,timedelta
from pathlib import Path
from xml.etree import ElementTree as ET
from center import M,V,read,sha,check,guard,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from settlement_index import REPORT,VERSION,POLICY as BASE
from sec_snapshot import PACKAGE,verify
from security_sources import BRANCH
SCRIPT=Path(__file__)
OUT=WORK/'V2.2终止事件核查'/sha(SCRIPT)[:16]
PROOF=OUT/'申报原件交叉复验.json'
POLICY=dict(BASE,目标='独立复核两版SEC申报索引，以及每个有关退市通知原件。记录版本变化。',
 输入='新版SEC完整压缩包、Nasdaq的XML或完整申报原件、此前两侧申报线索及观察键。',
 判断规则='不借用历史分区的定位结果。对每一名义主体查主包、附册，核对全部8-K系列。通知从交易所CIK整包重新圈定申报号，再逐份核原件、档号及类别。',
 修复边界='单独保留删改、新增和未对齐，不能从同档号自动得到身份或付款。两版EDGAR同源，不能当作两个独立的发行人。')
COLUMNS=('accessionNumber','form','items','filingDate','reportDate','acceptanceDateTime','primaryDocument','fileNumber')
def filings(z,cik,prefix):
    main=json.loads(z.read('CIK'+cik+'.json'))
    check(int(main['cik'])==int(cik),'CIK')
    files=main['filings']['files']
    for name in [None]+[r['name'] for r in files]:
        q=main['filings']['recent'] if name is None else json.loads(z.read(name))
        check(len(set(len(q[k]) for k in COLUMNS))==1,'原始列')
        for i,form in enumerate(q['form']):
            if form.startswith(prefix):
                yield tuple(str(q[k][i] or '') for k in COLUMNS)
def review_xml(n):
    path=BRANCH/n['source']
    b=path.read_bytes()
    check(hashlib.sha256(b).hexdigest()==n['source_sha256'] and path.stem==n['accession'],'原始凭证')
    if path.suffix=='.txt':b=b.split(b'<XML>',1)[1].split(b'</XML>',1)[0].strip()
    check(b'<!DOCTYPE' not in b,'非预期DTD')
    root=ET.fromstring(b)
    for k,tag in [('issuer_cik','issuer/cik'),('exchange_cik','exchange/cik'),('issuer_file_number','issuer/fileNumber'),
          ('class_text','descriptionClassSecurity'),('rule_provision','ruleProvision'),('issuer_name','issuer/entityName')]:
        check((root.findtext(tag) or '').strip()==n[k].strip(),'XML '+k)
def run():
    guard(OUT,4<<30)
    d=read(REPORT)
    check(sha(REPORT)=='83f1df1968512356339ec5e08460201952df513de64b14ff90ac583b3170be70'
         and all(sha(Path(k))==h for k,h in d['inputs'].items()) and d['plan']==sha(PLAN),'来源')
    ids=defaultdict(list);seen=set()
    for v in d['events']:
        ids[v['cik']].append(v)
        for x in v['windows']:
            check((x[0],v['id']) not in seen and x[1]<=v['day']<x[2],'窗口')
            seen.add((x[0],v['id']))
    check(len(seen)==2033 and len(ids)==1962,'范围')
    receipt=verify()
    diffs=[];stats=Counter();branches=Counter();issues=defaultdict(set);core={};sample=Counter()
    with zipfile.ZipFile(PACKAGE) as z:
        exchange={r[0]:r for r in filings(z,'0001354457','25-NSE')}
        for cik,records in sorted(ids.items()):
            reg=list(filings(z,cik,'8-K'))
            for v in records:
                sid=v['id'];day=date.fromisoformat(v['day'])
                new=Counter(r for r in reg if day-timedelta(days=7)<=date.fromisoformat(r[3])<=day+timedelta(days=14))
                prior=Counter(tuple(f[k] for k in COLUMNS) for f in v['filings'])
                stats['raw_events']+=1
                stats['matched']+=sum((prior&new).values())
                if prior!=new:
                    diffs.append(dict(id=sid,old=[list(x) for x in (prior-new).elements()],new=[list(x) for x in (new-prior).elements()]))
                for n in v['notices']:
                    check(n['issuer_cik']==cik and n['exchange_cik']=='0001354457','主体')
                    review_xml(n)
                    x=exchange.get(n['accession'])
                    check(x and x[1]==n['form'] and x[3]==n['filing_date'] and x[5]==n['original_time'],'交易所原包')
                    check(-14<=(date.fromisoformat(x[3])-day).days<=45,'期间')
                    stats['notice_links']+=1
                    issues[n['accession']].add(sid)
                pairs=[]
                for x in sorted((prior&new).elements()):
                    if '2.01' not in x[2].split(',') or not x[-1]:continue
                    for n in v['notices']:
                        if n['issuer_file_number']==x[-1] and n['class_hint'] in ('ordinary_text_candidate','common_text_candidate'):
                            pairs.append([x[0],n['accession']])
                if pairs:
                    stats['same_file_candidate']+=1
                    if len(pairs)==1:stats['one_pair']+=1
                    core[sid]=pairs
                if new==prior:check(sorted(v['links'])==sorted(pairs),'原档关系')
                branches[v['kind']]+=bool(pairs)
    for sid,day,kind,cik,acc,p,n,ticker in d['selection']['rows']:
        check([acc,n] in core[sid] and all(r['id']!=sid for r in diffs),'版本需重核')
        sample[kind]+=1
    stats['unique_notices']=len(issues)
    shared={k:sorted(v) for k,v in issues.items() if len(v)>1}
    stats['shared_notices']=len(shared)
    check(stats['notice_links']==1628 and len(core)<=878,'范围守恒')
    OUT.mkdir(exist_ok=True,parents=True)
    result=dict(program=sha(SCRIPT),policy=POLICY,snapshot=V,version=RULE,manual=VERSION,plan=sha(PLAN),source=sha(REPORT),
       registry=receipt,stats=dict(stats),differences=diffs,columns=list(COLUMNS),links=core,shared=shared,coverage=dict(branches),
       samples=dict(sample),eligible=False,applied=0)
    print(save_new(PROOF,result),dict(stats),len(diffs),branches,sample)
    check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'收益输入.lock'):run()
