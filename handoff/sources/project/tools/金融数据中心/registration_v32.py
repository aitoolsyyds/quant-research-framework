"""07T only. Check security titles at SEC acceptance, without asserting uninterrupted eligibility."""
from collections import Counter,defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import re,sys,time
import xml.etree.ElementTree as ET
from center import M,check,sha,read,write,guard,external_output_lock,now
from trial_v32 import TARGET,task_check,bind,csvfile,record,clock,SRC
from trial_risk_v32 import frame
from watch_actions_dec16 import records
from verify_trial_v32 import rows
from title_hold_v32 import OUT as PRIOR
from research_class_evidence import read_rows
from settlement_index_check import PACKAGE,filings
from sec_snapshot import RECEIPT,verify
from terminal_docs_v32 import RAW,verify_doc,fetch

SCRIPT=Path(__file__).resolve()
OUT=PRIOR/('登记封面-'+sha(SCRIPT)[:12])
REPORT=OUT/'封面复核.json'
FORMS=('10-K','10-Q','20-F','40-F','8-K')
TAGS=('Security12bTitle','TradingSymbol','SecurityExchangeName')

def master(line,pins):
    folder,doc,files,pool=frame(line,pins)
    p=files['nasdaqlisted.txt']
    bind(p,read(SRC/(line+'.json'))['sources'][str(p)],pins)
    issuers={}
    for r in records(files['tickers.zip']):
        t=r['ticker']
        if t not in pool or r['table']!='stocks':continue
        s=pool[t]['security_id']
        check(s=='SHARADAR:'+r['permaticker'] and s not in issuers and r['exchange']=='NASDAQ','stock key')
        ci=r['secfilings'].partition('CIK=')[2]
        check(not r['secfilings'] or re.fullmatch('[0-9]{10}',ci),'CIK')
        issuers[s]=(t,ci,pool[t]['directory_name'],r['category'])
    check(len(issuers)==len(pool),'pool')
    return doc,issuers

def tagged(p,t,cik):
    # Some EDGAR files contain only a printed HTML cover, others are inline XBRL.
    try:root=ET.parse(p)
    except ET.ParseError:
        return [],[],[]
    contexts={v.get('id'):v for v in root.findall('.//{*}context')}
    values=defaultdict(lambda:defaultdict(list))
    ids=set()
    for x in root.findall('.//{*}nonNumeric'):
        tag=x.get('name','').removeprefix('dei:')
        if tag not in TAGS+('EntityCentralIndexKey',):continue
        s=' '.join(''.join(x.itertext()).replace('\u200b',' ').split())
        if tag=='EntityCentralIndexKey':ids.add(s);continue
        values[x.get('contextRef')][tag].append(s)
    grouped=[]
    incomplete=[]
    for key,d in values.items():
        if t not in d['TradingSymbol']:continue
        ctx=contexts[key]
        cid=ctx.findtext('.//{*}identifier')
        if cid!=cik or any(len(d[k])!=1 for k in TAGS):
            incomplete.append(key)
            continue
        grouped.append(dict(context=key,cik=cid,end=ctx.findtext('.//{*}endDate') or ctx.findtext('.//{*}instant'),
                           title=d[TAGS[0]][0],symbol=t,venue=d[TAGS[2]][0]))
    return grouped,sorted(ids),incomplete

def kind(title):
    s=' '.join(title.lower().split())
    if 'rights to purchase' in s or 'warrant' in s:return '权利'
    if re.search(r'\bunits?\b|limited partner(ship)? interests?',s):return '单位或合伙权益'
    if re.search(r'deposit[ao]ry|\b(ads|adr)s?\b',s):return '存托证券'
    if 'beneficial interest' in s:return '受益权'
    if 'limited liability' in s:return '有限责任权益'
    if re.search(r'\b(common|ordinary) (stocks?|shares?)\b',s):return '普通股标题'
    return '股类另核'

def get_targets(pins):
    ref=PRIOR/'隔离对照.json'
    bind(ref,'5b8a775cfc64ae5d0ed40b2beb415028f42c1518764160c47d0573955908ea27',pins)
    lst=PRIOR/'类别待核.csv'
    bind(lst,read(ref)['files'][lst.name],pins)
    first,old=master('long',pins)
    second,new=master('short',pins)
    watch=defaultdict(list)
    for r in rows(lst):watch[r['永久ID']].append(r)
    check(len(watch)==46 and verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','index')
    pins[str(RECEIPT)]=sha(RECEIPT)
    with ZipFile(PACKAGE) as z:
        for s in sorted(watch,key=lambda s:old[s][0]):
            t,ci,name,category=old[s]
            check(old[s]==new[s] and len(watch[s])==2 and all(v['代码']==t and v['目录名称']==name for v in watch[s])
                 and {r['信号日'] for r in watch[s]}=={first['signal'],second['signal']},'both snapshots')
            choices=[v for v in filings(z,ci,FORMS) if v[1] in FORMS and v[3]>='2026-01-01' and clock(v[5])<=clock(first['cutoff'])]
            a=max(choices,key=lambda x:clock(x[5]))
            yield s,t,ci,name,category,a

def run(download):
    task_check()
    guard(OUT,2<<30)
    pins={}
    output=[['永久ID','代码','CIK','目录名称','供应商类别','封面登记类别','原件证券标题','原件交易所','同代码行数','主体数',
             '口径','表单','申报号','SEC受理UTC','本次原件收件UTC','原件地址','处理']]
    proofs={}
    for s,t,ci,name,category,a in get_targets(pins):
        rel=str(int(ci))+'/'+a[0].replace('-','')+'/'+a[6]
        p=RAW/rel
        if not p.exists():
            check(download and not p.with_suffix('.part').exists() and not p.with_suffix('.htm.json').exists(),'missing '+rel)
            guard(p,2<<30)
            try:fetch(rel)
            except Exception as exc:
                write(PRIOR/('取件异常-'+t+'-'+str(time.time_ns())+'.json'),dict(at=now(),ticker=t,sec=rel,
                      status=getattr(exc,'code',None),error=type(exc).__name__,retry_after=getattr(exc,'headers',{}).get('Retry-After')))
                raise
        rec=verify_doc(rel)
        tagged_rows,ids,unresolved=tagged(p,t,ci)
        printed=[[j,c] for j,c in read_rows(p.read_text()) if c[1]==t]
        check(not unresolved and (not ids or ci in ids),'source '+t)
        if tagged_rows:
            pairs=[(r['title'],r['venue']) for r in tagged_rows]
            method='同上下文'
        else:
            pairs=[(c[0],c[2]) for _,c in printed]
            method='仅封面同一行'
        check(pairs and all(re.search('nasdaq',v,re.I) for _,v in pairs),'venue '+t)
        kinds=sorted(set(kind(title) for title,_ in pairs))
        issue=' / '.join(kinds)
        if len(ids)>1:reason='共同申报不外推'
        elif len(pairs)>1:reason='同代码多行，保留所有类别'
        elif issue=='普通股标题':
            reason='仅确认登记名称，另查基金范围与历史交易状态'
        elif issue in ('存托证券','单位或合伙权益'):reason='该记录不作直接普通股'
        else:reason='权益性质另核'
        proofs[t]=dict(accession=a[0],sid=s,path=rel,receipt=rec,identifiers=ids,contexts=tagged_rows,printed=printed)
        output.append([s,t,ci,name,category,issue,' / '.join(x[0] for x in pairs),' / '.join(x[1] for x in pairs),
              len(pairs),len(ids) or '',method,a[1],a[0],a[5],rec['at'],'https://www.sec.gov/Archives/edgar/data/'+rel,reason])
    with TemporaryDirectory(dir=PRIOR) as td:
        tmp=Path(td)/'cover'
        tmp.mkdir()
        csvfile(tmp/'逐股登记与疑点.csv',output)
        result=dict(grade='C',formal=False,returns_read=False,code=sha(SCRIPT),inputs=pins,records=proofs,
            counts=dict(Counter(x[5] for x in output[1:])),files={p.name:sha(p) for p in tmp.iterdir()},
            scope='11 月末前已受理的指定表单中最近一份。非完整变更历史，不将后取原件计为当时已收，不替换原榜。')
        write(tmp/REPORT.name,result)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==result and all(sha(OUT/k)==v for k,v in result['files'].items()),'saved')
        record('03',REPORT)
        print(REPORT,sha(REPORT),result['counts'])

if __name__=='__main__':
    check(sys.argv[1:] in ([],['--fetch']),'mode')
    with external_output_lock(M/'V3.2.lock'),external_output_lock(M/'SEC新增历史包.lock'):
        run(len(sys.argv)>1)
