"""Q17. Inspect full Form 4 transaction prices without using price or date as match keys."""
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
from xml.etree import ElementTree as ET
from datetime import datetime
import re
from insider_nature_queue import BIND,QUEUE,READY,RAW,SUMMARY,WORKDIR
from normalize import connect
from center import M,V,check,read,guard,sha,external_output_lock
from governance import PLAN,RULE
from evidence import save_new
SCRIPT=Path(__file__)
DEST=WORKDIR/('原件价格核对-'+sha(SCRIPT)[:16])
RESULT=DEST/'原件价格核对.json'
def number(x):
    if x in (None,''):return None
    n=Decimal(x)
    check(n.is_finite(),'金额格式')
    return n
def classify(raw,vendor,sec,exercise):
    x,y,z,k=map(number,(raw,vendor,sec,exercise))
    if x is None:
        if y is None and z is None:return 'THREE_EMPTY'
        if y is None:return 'ORIGINAL_VENDOR_EMPTY'
        if z is None:return 'ORIGINAL_INDEX_EMPTY'
        return 'ORIGINAL_EMPTY'
    if y==z==x:return 'THREE_EXACT'
    if y==x:return 'ORIGINAL_VENDOR'
    if x==z:
        if y is None:return 'VENDOR_EMPTY'
        if y==k:return 'VENDOR_EQUALS_EXERCISE'
        return 'ORIGINAL_INDEX'
    if y is None:return 'VENDOR_EMPTY_INDEX_DIFF'
    if y==k:return 'EXERCISE_AND_INDEX_DIFF'
    return 'NO_EXACT_PRICE'
def controls():
    for args,answer in [
        (('0','','0.0','0'),'VENDOR_EMPTY'),(('0','12.75','0','12.75'),'VENDOR_EQUALS_EXERCISE'),
        (('29.391','29.391','29.39',''),'ORIGINAL_VENDOR'),(('','','',''),'THREE_EMPTY'),
        (('','0','0',''),'ORIGINAL_EMPTY'),(('1','1.00','1.0',''),'THREE_EXACT'),
        (('11.535','11.534','11.53',''),'NO_EXACT_PRICE')]:
        check(classify(*args)==answer,'边界测试')
def parse(path,acc):
    b=path.read_bytes()
    def head(pattern):
        s,=re.findall(pattern,b,re.M)
        return s.decode().strip()
    check(head(rb'^ACCESSION NUMBER:\s*([\d-]+)')==acc,'申报号')
    filed=datetime.strptime(head(rb'^FILED AS OF DATE:\s*(\d+)'),'%Y%m%d').date().isoformat()
    accepted=head(rb'^<ACCEPTANCE-DATETIME>(\d{14})')
    xml,=re.findall(rb'<ownershipDocument\b.*?</ownershipDocument>',b,re.S)
    doc=ET.fromstring(xml)
    for tag in doc.iter():tag.tag=tag.tag.split('}')[-1]
    return doc,dict(original_filed=filed,acceptance_header=accepted,form=doc.findtext('documentType'),
        symbol=doc.findtext('issuer/issuerTradingSymbol'),issuer=doc.findtext('issuer/issuerCik'),
        reporters=[n.findtext('reportingOwnerId/rptOwnerCik') for n in doc.findall('reportingOwner')])
def value(n,tag):
    return (n.findtext(tag) or '').strip()
def pick(row,doc,header):
    tab={'NONDERIV_TRANS':'nonDerivativeTransaction','DERIV_TRANS':'derivativeTransaction'}[row['branch']]
    out=dict(pk=[row[k] for k in ('ticker','date','formtype','ownername','rownum')],source=[row[k] for k in ('q','branch','acc','sk')],
       vendor=row['vendor_price'],quarter=row['price'],previous=row['pricing'],complete_group=row['complete_group'],
       provider_known=None,eligible=False,applied=False)
    if not (header['original_filed']==row['day'] and header['issuer']==row['issuer'] and
        header['reporters'].count(row['reporter'])==1 and header['form']==row['form']):
        return dict(out,status='HEADER_DIFFERENCE')
    matches=[];loose=0
    for j,n in enumerate(doc.findall('.//'+tab),1):
        if not (value(n,'transactionCoding/transactionCode')==row['code']
            and value(n,'transactionAmounts/transactionAcquiredDisposedCode/value')==row['kind'][1:]
            and value(n,'ownershipNature/directOrIndirectOwnership/value')==row['directness']
            and number(value(n,'transactionAmounts/transactionShares/value'))==row['qty']
            and number(value(n,'postTransactionAmounts/sharesOwnedFollowingTransaction/value'))==number(row['balance'])
            and value(n,'securityTitle/value')==row['title']):continue
        loose+=1
        if value(n,'ownershipNature/natureOfOwnership/value')==row['nature']==row['vendor_nature']!='':matches.append((j,n))
    out.update(before_nature=loose,after_nature=len(matches))
    if len(matches)!=1:return dict(out,status='NO_UNIQUE_XML')
    j,n=matches[0];raw=value(n,'transactionAmounts/transactionPricePerShare/value')
    exercise=value(n,'conversionOrExercisePrice/value')
    day=value(n,'transactionDate/value')
    ids=[f.attrib['id'] for f in n.iter('footnoteId')]
    refs=Counter(f.get('id') for f in doc.findall('footnotes/footnote') if ''.join(f.itertext()).strip())
    missing=sorted(set(i for i in ids if refs[i]!=1))
    check(row['vendor_day']==row['trade_day'],'前序日期')
    out.update(index=j,footnotes=ids,unverified_refs=missing,original_price=raw,exercise=exercise,original_date=day,
        same_day=day==row['vendor_day'],same_ticker=row['ticker']==header['symbol'],
        comparison=classify(raw,row['vendor_price'],row['price'],exercise))
    return dict(out,status='XML_LOCATED')
def collect():
    check(sha(BIND)=='af28abe73bb3152154eef58d50484a35b6a9197273bb0914fa1a12eb86f3ec30' and
        read(BIND)['queue']==sha(QUEUE) and read(BIND)['scope']==sha(SUMMARY) and read(BIND)['plan']==sha(PLAN),'队列')
    selected=defaultdict(list)
    with connect() as db:
        cur=db.execute('select * from read_parquet(?) where inspect_xml order by acc,branch,sk',[str(QUEUE)])
        names=[c[0] for c in cur.description]
        for rec in cur.fetchall():
            r=dict(zip(names,rec,strict=True))
            check(not r['eligible'] and not r['flags'] and r['anchor_hits']==r['reverse_hits']==1,'范围')
            selected[r['acc']].append(r)
    return selected
def run():
    guard(DEST,4<<30);controls();selected=collect()
    receipt=read(READY);src=read(BIND)['files']
    check(receipt['queue']==sha(BIND) and set(receipt['refs'])==set(src)==set(selected) and len(src)==260,'文件清单')
    status=Counter();out=Counter();by=Counter();docs={};other=Counter();allrows=[]
    for acc,rows in sorted(selected.items()):
        p=RAW/src[acc]['path'];dirent=receipt['refs'][acc]
        check(sha(p)==dirent['file'] and sha(p.with_suffix('.txt.json'))==dirent['receipt'] and len(rows)==src[acc]['rows'],'原件')
        doc,header=parse(p,acc);entries=[pick(r,doc,header) for r in rows];used=set()
        for e in entries:
            status[e['status']]+=1
            if e['status']=='XML_LOCATED':
                key=(e['source'][1],e['index'])
                check(key not in used,'原件一对多');used.add(key)
                out[e['comparison']]+=1;by[e['previous']+'/'+e['comparison']]+=1
                other['different_day']+=int(not e['same_day']);other['different_symbol']+=int(not e['same_ticker'])
                other['missing_note']+=int(bool(e['unverified_refs']));other['resolved_by_nature']+=int(e['before_nature']>1)
        docs[acc]=dict(path=str(p),digest=sha(p),header=header,checks=entries)
        allrows.extend(entries)
    check(len(allrows)==len({tuple(e['pk']) for e in allrows})==len({tuple(e['source']) for e in allrows})==819,'全期')
    DEST.mkdir(exist_ok=True,parents=True)
    result=dict(program=sha(SCRIPT),source=sha(READY),queue=sha(BIND),snapshot=V,version=RULE,plan=sha(PLAN),
       status=dict(status),prices=dict(out),by_prior=dict(by),other=dict(other),docs=docs,eligible=False,applied=0,
       limits='按原件定位后方比较日期及价格。金额、股数、行权价、证券简称、修订与到达时点另验。原件与季度提取同源。')
    print(save_new(RESULT,result),dict(status),dict(by),dict(other))
if __name__=='__main__':
    with external_output_lock(M/'内部人原件价格.lock'):run()
