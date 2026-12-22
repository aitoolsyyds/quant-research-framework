"""Replay all derivative rows of the selected filings from the ZIP members, independently of Parquet."""
from collections import Counter,defaultdict
import csv,io,zipfile,re
from datetime import date,datetime
from decimal import Decimal
from pathlib import Path
from xml.dom.minidom import parseString
from center import M,V,guard,read,sha,check,external_output_lock
from evidence import acquisition,save_new
from governance import PLAN,RULE,SNAP
from insider_sources import ROOT as Z
from insider_price_filings import RESULT,OUT,TASKS,RECEIPT,RAW,REPORT
SCRIPT=Path(__file__)
PROOF=OUT/('双原包与完整申报-'+sha(SCRIPT)[:16]+'.json')
def inputs():
    guard(OUT,4<<30)
    check(sha(RESULT)=='e0ec4063a309f1014e25d76bf4cf1a6170077926b0dfc9a40e44224643117616'
       and sha(REPORT)=='ed0acef87da09c46e2b1f509cedebd3eac3d3d1ffa5cf45e88dc4292ee3ee3e4','冻结结果')
    prior=read(RESULT)
    check(prior['source']==sha(TASKS) and prior['receipt']==sha(RECEIPT) and prior['plan']==sha(PLAN)
        and prior['snapshot']==V and prior['version']==RULE and not prior['eligible'] and not prior['applied'],'来源')
    return prior['docs']

def vendor(docs):
    cfg=read(SNAP)['insiders'];p=Path(cfg['path']);meta=acquisition()['tables']['insiders']
    check(sha(p)==meta['sha256'],'原始供应商包')
    expect={tuple(row['pk']):row for doc in docs.values() for row in doc['checks']}
    check(len(expect)==532,'供应商主键')
    fields={'securityadcode':'kind','transactioncode':'code','transactionpricepershare':'vendor_price',
        'priceexercisable':'vendor_exercise','transactionshares':'qty','transactionvalue':'vendor_value',
        'securitytitle':'vendor_title','natureofownership':'vendor_nature','transactiondate':'vendor_day'}
    found={}
    with zipfile.ZipFile(p) as z:
        member,=[n for n in z.namelist() if n.lower().endswith('.csv')]
        with z.open(member) as f:
            records=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
            names=next(records)
            check(names==cfg['fields'] and [names[i] for i in [0,1,2,3,-1]]==['ticker','date','formtype','ownername','rownum'],'字段')
            tickers={k[0] for k in expect}
            for i,row in enumerate(records,1):
                if i%2000000==0:guard(OUT,4<<30)
                if len(row)!=len(names):raise ValueError(i)
                if row[0] not in tickers:continue
                key=(*row[:4],row[-1])
                if key not in expect:continue
                check(key not in found and all(row[names.index(k)]==expect[key][v] for k,v in fields.items()),'原始记录与核验结果不符')
                found[key]=i
    check(i==meta['rows'] and set(found)==set(expect),'供应商整表核查')
    return dict(archive=meta['sha256'],member=member,scanned=i,fields=fields,rows=[[list(k),v] for k,v in sorted(found.items())])

def raw_quarters(docs):
    refs=read(REPORT)['archives'];by_q=defaultdict(set)
    for acc,doc in docs.items():
        q,={r['key'][0] for r in doc['checks']}
        by_q[q].add(acc)
    data=defaultdict(lambda:defaultdict(list));sources={}
    for q,ids in sorted(by_q.items()):
        guard(OUT,4<<30)
        p=Z/(q+'.zip');check(sha(p)==refs[q],'季度原包 '+q)
        sources[q]=refs[q]
        with zipfile.ZipFile(p) as z:
            for table in ('DERIV_TRANS','SUBMISSION','REPORTINGOWNER'):
                member,=[n for n in z.namelist() if Path(n).name.upper()==table+'.TSV']
                with z.open(member) as f:
                    rd=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),delimiter='\t',strict=True)
                    fields=next(rd);check(fields[0]=='ACCESSION_NUMBER' and len(set(fields))==len(fields),'季度字段')
                    for pos,row in enumerate(rd,1):
                        if row and row[0] in ids:
                            check(len(row)==len(fields),'季度记录宽度')
                            data[row[0]][table].append(dict(zip(fields,row),record=pos))
    check(set(data)==set(docs) and len(sources)==57,'申报完整性')
    return sources,data

def num(x):
    if not x:return None
    n=Decimal(x);check(n.is_finite(),'有限数')
    return n

def xml_day(s):
    # Retain the supplied lexical date and offset separately. No inferred time of day.
    if not s:return None
    m=re.fullmatch(r'(\d{4}-\d\d-\d\d)(Z|[+-](?:(?:0\d|1[0-3]):[0-5]\d|14:00))?',s)
    check(m is not None,'不支持的日期 '+s)
    return date.fromisoformat(m[1]).isoformat()

def extract(acc,path):
    raw=path.read_bytes()
    xml,=re.findall(rb'<ownershipDocument\b.*?</ownershipDocument>',raw,re.S)
    check(b'<!ENTITY' not in xml.upper() and b'<!DOCTYPE' not in xml.upper(),'XML')
    def text(n,tag):
        nodes=n.getElementsByTagName(tag)
        if not nodes:return ''
        one,=nodes
        return ''.join(x.data for x in one.childNodes if x.nodeType in (3,4)).strip()
    with parseString(xml) as d:
        issuer=text(d,'issuerCik');owners=[text(o,'rptOwnerCik') for o in d.getElementsByTagName('reportingOwner')]
        entries=[]
        for idx,n in enumerate(d.getElementsByTagName('derivativeTransaction'),1):
            def val(name):
                found=n.getElementsByTagName(name)
                if not found:return ''
                one,=found
                return text(one,'value')
            def notes(name):
                return sorted(x.getAttribute('id') for group in n.getElementsByTagName(name)
                              for x in group.getElementsByTagName('footnoteId'))
            sig=(val('securityTitle'),text(n,'transactionCode'),val('transactionAcquiredDisposedCode'),
                 val('directOrIndirectOwnership'),num(val('transactionShares')),num(val('sharesOwnedFollowingTransaction')))
            entries.append((sig,dict(idx=idx,price=val('transactionPricePerShare'),exercise=val('conversionOrExercisePrice'),
               nature=val('natureOfOwnership'),day=val('transactionDate'),total=val('transactionTotalValue'),
               trade_notes=notes('transactionPricePerShare'),exercise_notes=notes('conversionOrExercisePrice'))))
        return issuer,owners,text(d,'documentType'),entries

def quarterly(r):
    key=(r['SECURITY_TITLE'],r['TRANS_CODE'],r['TRANS_ACQUIRED_DISP_CD'],r['DIRECT_INDIRECT_OWNERSHIP'],
         num(r['TRANS_SHARES']),num(r['SHRS_OWND_FOLWNG_TRANS']))
    def refs(field):
        return sorted(x.strip() for x in r[field].split(',') if x.strip())
    return key,dict(sk=r['DERIV_TRANS_SK'],record=r['record'],price=r['TRANS_PRICEPERSHARE'],exercise=r['CONV_EXERCISE_PRICE'],
        nature=r['NATURE_OF_OWNERSHIP'],day=datetime.strptime(r['TRANS_DATE'],'%d-%b-%Y').date().isoformat() if r['TRANS_DATE'] else None,
        total=r['TRANS_TOTAL_VALUE'],trade_notes=refs('TRANS_PRICEPERSHARE_FN'),exercise_notes=refs('CONV_EXERCISE_PRICE_FN'))

def compare(acc,doc,part,p):
    issuer,owners,form,entries=extract(acc,p)
    sub,=part['SUBMISSION']
    check(sub['ISSUERCIK']==issuer==doc['header']['issuer'] and sub['DOCUMENT_TYPE']==form==doc['header']['form']
        and sorted(x['RPTOWNERCIK'] for x in part['REPORTINGOWNER'])==sorted(owners)==sorted(doc['header']['reporters']),'身份 '+acc)
    sec=[quarterly(r) for r in part['DERIV_TRANS']]
    unique={v['sk']:v for sig,v in sec}
    check(len(unique)==len(sec)==len(entries)==doc['xml_rows'],'数量 '+acc)
    left=Counter(k for k,v in entries);right=Counter(k for k,v in sec)
    keysets=defaultdict(list)
    for k,v in sec:keysets[k].append(v)
    selected=defaultdict(list)
    for row in doc['checks']:
        check(row['key'][1]==acc and row['reporter'] in owners and not row['eligible'] and not row['applied'],'指针')
        selected[row['key'][2]].append(row)
    matches=[];unlinked=[];used=set()
    for sig,original in entries:
        if left[sig]!=1 or right[sig]!=1:
            unlinked.append(dict(index=original['idx'],candidates=[v['sk'] for v in keysets[sig]]))
            continue
        raw,=keysets[sig];sk=raw['sk'];used.add(sk)
        for r in selected.get(sk,[]):
            check(original['idx']==r['index'] and all(raw[f]==r['sec_'+f] and original[f]==r['xml_'+f]
                for f in ('day','price','exercise','nature','total')),'独立字段回读 '+acc)
            for f,k in [('trade_notes','transaction_note'),('exercise_notes','exercise_note')]:
                check(sorted(r[k]['xml'])==original[f] and sorted(r[k]['index'])==raw[f],'脚注')
        matches.append(dict(original=original,quarterly=raw,selected=len(selected.get(sk,[])),
            same_calendar_day=xml_day(original['day'])==raw['day'],different_nature=original['nature']!=raw['nature']))
    check(set(selected)<=used,'已选键不能复现 '+acc)
    state='UNRESOLVED'
    if not unlinked:
        before=[m['original']['nature'] for m in matches];after=[m['quarterly']['nature'] for m in matches]
        if before==after:state='EQUAL'
        elif [v for v in before if v]+['']*before.count('')==after:state='NONEMPTY_PREFIX'
        elif sorted(before)==sorted(after):state='PERMUTED'
        else:state='OTHER'
    return dict(matches=matches,unlinked=unlinked,unassigned_sec=sorted(set(unique)-used),
       same_signatures=left==right,nature_status=state,quarterly_rows=len(sec),keys_not_selected=sorted(set(unique)-set(selected)))

def audit(docs,src,data):
    files=read(TASKS)['files'];receipts=read(RECEIPT)['files']
    check(set(files)==set(docs)==set(receipts),'原件范围')
    outputs={};trade=set();nature=set();dates=[];vendors=[]
    for acc,doc in sorted(docs.items()):
        p=RAW/files[acc];m=p.with_suffix('.txt.json')
        check(sha(p)==receipts[acc]['file']==read(m)['sha256'] and sha(m)==receipts[acc]['receipt'],'XML原件')
        result=compare(acc,doc,data[acc],p)
        q,={r['key'][0] for r in doc['checks']}
        result['quarter']=q
        check(q in src,'季度绑定')
        outputs[acc]=result
        for row in doc['checks']:
            key=tuple(row['key'])
            if row['xml_nature']!=row['sec_nature']:nature.add(key)
            if row['xml_day']!=row['vendor_day'] or row['xml_day']!=row['sec_day']:
                dates.append(dict(key=list(key),raw=row['xml_day'],vendor=row['vendor_day'],sec=row['sec_day'],
                    same_calendar=xml_day(row['xml_day'])==row['vendor_day']==row['sec_day']))
            if row['code'] in ('P','S') and row['prior']=='EXERCISE_EXACT':
                check(num(row['vendor_price'])==num(row['xml_exercise'])!=num(row['xml_price'])
                    and num(row['xml_price']) is not None,'交易价差异')
                trade.add(key)
                vendors.append(dict(pk=row['pk'],key=row['key'],positive=num(row['xml_price'])>0,
                    price_notes=bool(row['transaction_note']['xml'] or row['exercise_note']['xml'])))
    matches=[m for doc in outputs.values() for m in doc['matches']]
    n=sum(doc['quarterly_rows'] for doc in outputs.values())
    direct=sum(m['selected']>0 for m in matches)
    extra=sum(not m['selected'] for m in matches)
    pending=sum(len(doc['unlinked']) for doc in outputs.values())
    check(n==567==direct+extra+pending and direct==528 and sum(m['selected'] for m in matches)==532
          and n-direct==sum(len(doc['keys_not_selected']) for doc in outputs.values())==39,'双向覆盖')
    check(len(trade)==len(nature)==54 and len(trade&nature)==8,'两组不同异常')
    return dict(docs=outputs,trade=vendors,not_same_text=dates,
        summary=dict(quarter_count=len(src),filings=len(outputs),total=n,selected=direct,extra=extra,pending=pending,
            nature_profiles=dict(Counter(z['nature_status'] for z in outputs.values())),
            different_nature=sum(m['different_nature'] for m in matches),selected_different_nature=len(nature),
            selected_trade=len(trade),both=len(trade&nature),union=len(trade|nature),
            price_notes=sum(r['price_notes'] for r in vendors),positive=sum(r['positive'] for r in vendors),
            lexical_only=sum(r['same_calendar'] for r in dates)))
def run():
    docs=inputs();src,data=raw_quarters(docs)
    report=audit(docs,src,data)
    print(report['summary'],flush=True)
    report.update(program=sha(SCRIPT),prior=sha(RESULT),snapshot=V,version=RULE,plan=sha(PLAN),archives=src,
        vendor=vendor(docs),eligible=False,applied=0,
        limits=['按 XML 与季度原包原始字段查差，不替代独立来源。持有性质前移形态不证明成因。',
                '未选行保留独立行号。无法唯一定位的交易不按顺序配对，不改供应商字段。',
                '仅比对原始日历日期，保留偏移。不得补出公告时分或实际到达时点。'])
    print(save_new(PROOF,report),flush=True)
if __name__=='__main__':
    with external_output_lock(M/'申报完整交易复查.lock'):run()
