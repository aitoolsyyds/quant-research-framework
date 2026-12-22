"""Independent XML replay for exception keys. Preserve unknowns and never post overrides."""
from collections import Counter
from datetime import datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from pathlib import Path
import re
import os
import sys
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET

from center import M, O, V, check, external_output_lock, guard, now, read, sha
from evidence import save_new
from filing_history import fetch
from governance import RULE, PLAN, WORK
from insider_match import BASE, PROGRAM, PRIOR
from insider_index import INDEX

RAW = O/'01_原始数据源/SEC/原始申报文件'
SCRIPT=Path(__file__)
OUT = WORK/'内部人原件复核'/sha(SCRIPT)[:16]
RULES = {
    '目标':'核对先前规则标记的内部人异常，分开原始申报、SEC 季度提取和供应商变换。',
    '范围':'给定比对批次全部例外，逐份回查具有唯一候选的申报原文，未定位者不排除。',
    '业务边界':'原件与季度提取来自同一申报，原件也可能有错，价格和日期不作为选中交易的条件。',
    '输入':'原始 SEC 完整申报文本、季度索引、供应商源键与既有独立 CSV 例外清单。',
    '输出':'逐键记录申报号、原件摘要、交易节点序号、日期、原始申报时钟、价格、脚注引用及缺口。',
    '判断规则':'按接收头、申报号、原修订类型、公司及持有人 CIK、交易表、方向、代码、股数、余额、直接性和 SEC 证券标题核对。多项或零项不选。仅标题冲突时单列原件候选，不并入命中。',
    '核验依据':'SEC EDGAR 完整申报的 SGML 头、ownershipDocument、transactionAmounts 和脚注。',
    '容差':'Decimal 数值精确，空值不等于零。保留一切差异，未经时间证据不代填供应商到达时间。',
    '异常分类':'原件缺失或标识不足为 D，矛盾 E。原件与季度表同值只说明申报内容可复现。',
    '修复方法':'原件、脚注、证券类别和交易对价分别复核，联查更正申报和相关派生字段。',
    '修复边界':'不得改写原件、按绝对值改价、按比例分摊合计款或自拟真实交易日期。',
    '关联影响':'Q03、Q14、Q17、Q22，内部人交易金额、均价、头寸及事件顺序。',
    '独立验收':'XML 不使用季度表行号作原文序号，重新从原件筛选交易。保留原件与每个版本间独立比较。',
    '失败恢复':'按原件和摘要复用，未找到另列。限流或服务拒绝时停止请求，恢复后只获取未有原件。',
    '完成条件':'全部例外可回溯、分母守恒，未匹配与已定位、冲突和可用性分别统计，不赋予研究资格。',
    '持续维护':'后续修订、发布变化及解析规则变化保留前一版本，重验涉及键及其依赖。'}

def decimal(value):
    try:
        result=Decimal(value)
        if result.is_finite():
            return result
    except (InvalidOperation,ValueError,TypeError):
        pass
    return None

def comparison(left,right):
    if not left and not right:
        return 'BOTH_BLANK'
    a,b=decimal(left),decimal(right)
    if a is None or b is None:
        return 'MISSING_OR_FORMAT'
    return 'EXACT' if a==b else 'DIFFERENT'

def relative(row):
    cik,acc=row['issuer'],row['sec']['acc']
    check(re.fullmatch(r'\d{10}',cik) and re.fullmatch(r'\d{10}-\d{2}-\d{6}',acc),'accession path')
    return f"{int(cik)}/{acc.replace('-','')}/{acc}.txt"

def matches(element,row,require_title=True):
    def value(key):
        return (element.findtext(key) or '').strip()
    direct=value('ownershipNature/directOrIndirectOwnership/value')
    remaining=value('postTransactionAmounts/sharesOwnedFollowingTransaction/value')
    category=value('transactionAmounts/transactionAcquiredDisposedCode/value')
    qty=decimal(value('transactionAmounts/transactionShares/value'))
    vendor=decimal(row['transactionshares'])
    return ((not require_title or value('securityTitle/value')==row['sec']['sec_title'].strip())
        and direct==row['directorindirect'] and category==row['securityadcode'][1:]
        and value('transactionCoding/transactionCode')==row['transactioncode']
        and qty is not None and vendor is not None and qty==abs(vendor)
        and comparison(remaining,row['sharesownedfollowingtransaction']) in ('EXACT','BOTH_BLANK'))

def attachment(row,body,online):
    names=re.findall(rb'^<FILENAME>([A-Za-z0-9_.-]+\.xml)\s*$',body,re.M)
    if len(names)!=1:
        return None
    return xml_file((RAW/relative(row)).with_name(names[0].decode('ascii')),online)

def xml_file(path,online):
    meta=path.with_suffix('.xml.json')
    url='https://www.sec.gov/Archives/edgar/data/'+str(path.relative_to(RAW))
    if online and not path.exists():
        guard(path)
        time.sleep(1.1)
        request=urllib.request.Request(url,headers={'User-Agent':'Quant research contact contact.invalid'})
        with urllib.request.urlopen(request,timeout=40) as response:
            data=response.read(16<<20)
            check(response.status==200 and response.geturl()==url and len(data)<16<<20 and
                  int(response.headers.get('Content-Length',len(data)))==len(data)
                  and b'<ownershipDocument' in data and b'</ownershipDocument>' in data,'SEC XML response')
        tmp=path.with_suffix('.xml.part')
        with tmp.open('wb') as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        if not meta.exists():
            save_new(meta,dict(url=url,at=now(),sha256=sha(tmp),bytes=len(data)))
        check(read(meta)['sha256']==sha(tmp) and read(meta)['url']==url,'XML download changed')
        tmp.rename(path)
    if not path.exists():
        return None
    info=read(meta)
    check(sha(path)==info['sha256'] and info['url']==url and path.stat().st_size==info['bytes'],'attachment drift')
    return path

def index_source(row,online=False):
    """Use the SEC filing detail page as header, and its linked unstyled XML as body."""
    acc=row['sec']['acc']
    index=(RAW/relative(row)).with_name(acc+'-index.htm')
    if not index.exists():
        if not online:
            return None
        fetch(str(index.relative_to(RAW)))
    receipt=read(index.with_suffix('.htm.json'))
    base='/Archives/edgar/data/'+str(index.parent.relative_to(RAW))+'/'
    check(sha(index)==receipt['sha256'] and receipt['url']=='https://www.sec.gov'+base+index.name,'index digest')
    html=index.read_text()
    number=re.search(r'<title>EDGAR Filing Documents for ([0-9-]+)</title>',html)
    links=re.findall('href="'+re.escape(base)+r'([\w.-]+\.xml)"',html,re.I)
    if not number or number[1]!=acc or len(set(links))!=1:
        return None
    def value(label):
        match=re.search(r'<div class="infoHead">'+label+r'</div>\s*<div class="info">([\d :-]+)</div>',html)
        check(match is not None,'missing index field '+label)
        return match[1]
    header=(number[1],datetime.strptime(value('Filing Date'),'%Y-%m-%d').strftime('%Y%m%d'),
            datetime.strptime(value('Accepted'),'%Y-%m-%d %H:%M:%S').strftime('%Y%m%d%H%M%S'))
    path=xml_file(index.with_name(links[0]),online)
    if not path:
        return None
    return path,header,dict(index=str(index),index_sha=sha(index),index_receipt=sha(index.with_suffix('.htm.json')))

def parse(row,body,online=False,header=None):
    rec=row['sec']
    documents=re.findall(rb'<ownershipDocument\b.*?</ownershipDocument>',body,re.S)
    if len(documents)!=1:
        return dict(status='XML_COUNT',count=len(documents))
    supplement={}
    try:
        root=ET.fromstring(documents[0])
    except ET.ParseError:
        xml=attachment(row,body,online)
        if xml is None:
            return dict(status='PARSE_REVIEW')
        parts=re.findall(rb'<ownershipDocument\b.*?</ownershipDocument>',xml.read_bytes(),re.S)
        # Compare only the specific observed EDGAR line break. Parse the actual attachment unchanged.
        shape,substitutions=re.subn(rb'</(footno|footn|foo)\r?\n(te|ote|tnote)>',
                                    lambda m:b'</'+m[1]+m[2]+b'>',documents[0])
        if substitutions!=1 or len(parts)!=1 or shape!=parts[0]:
            return dict(status='XML_ATTACHMENT_CONFLICT',attachment=str(xml),digest=sha(xml))
        root=ET.fromstring(parts[0])
        supplement=dict(attachment=str(xml),digest=sha(xml),wrap='closing footnote in complete submission')
    for node in root.iter():
        node.tag=node.tag.split('}')[-1]
    def first(pattern):
        found=re.search(pattern,body)
        return found[1].decode('ascii') if found else ''
    a=first(rb'ACCESSION NUMBER:\s+([\d-]+)')
    filed=first(rb'FILED AS OF DATE:\s+(\d{8})')
    stamp=first(rb'<ACCEPTANCE-DATETIME>(\d{14})')
    if header is not None:
        a,filed,stamp=header
    issuer=(root.findtext('issuer/issuerCik') or '').strip().zfill(10)
    owners=[(node.text or '').strip().zfill(10) for node in root.findall('reportingOwner/reportingOwnerId/rptOwnerCik')]
    form=root.findtext('documentType')
    actual=row['formtype'][-1]+('/A' if row['formtype'].startswith('RESTATED - ') else '')
    reporter=rec['reporter'].strip().zfill(10)
    if (a!=rec['acc'] or issuer!=row['issuer'] or reporter=='0000000000' or owners.count(reporter)!=1
        or actual!=form or filed!=row['date'].replace('-','')):
        return dict(status='HEADER_CONFLICT',accession=a,filing= filed,issuer=issuer,form=form)
    result=dict(accepted_raw=stamp,reported=root.findtext('periodOfReport'),available_utc=None,vendor_arrival=None,**supplement)
    paths={'NONDERIV_TRANS':'nonDerivativeTable/nonDerivativeTransaction',
           'DERIV_TRANS':'derivativeTable/derivativeTransaction'}
    if rec['branch'] not in paths:
        return dict(**result,status='HOLDING_REVIEW')
    elements=root.findall(paths[rec['branch']])
    hits=[(i,x) for i,x in enumerate(elements,1) if matches(x,row)]
    if not hits:
        candidates=[(i,x) for i,x in enumerate(elements,1) if matches(x,row,False)]
        if len(candidates)==1:
            i,x=candidates[0]
            return dict(**result,status='TITLE_CONFLICT',alternative=i,
                        xml_title=x.findtext('securityTitle/value'),quarter_title=rec['sec_title'],
                        xml_price=x.findtext('transactionAmounts/transactionPricePerShare/value'),
                        xml_date=x.findtext('transactionDate/value'),quarter_price=rec['sec_price'])
    if len(hits)!=1:
        return dict(**result,status='NODE_UNRESOLVED',count=len(hits),nodes=len(elements))
    ordinal,tx=hits[0]
    date=tx.findtext('transactionDate/value','').strip()
    price=tx.findtext('transactionAmounts/transactionPricePerShare/value','').strip()
    notes={n.get('id'):''.join(n.itertext()) for n in root.findall('footnotes/footnote')}
    refs=[n.get('id') for n in tx.findall('transactionAmounts/transactionPricePerShare/footnoteId')]
    try:
        trade=datetime.strptime(date,'%Y-%m-%d').date()
        future=trade>datetime.strptime(filed,'%Y%m%d').date()
    except ValueError:
        future=None
    return dict(**result,status='NODE_LOCATED',ordinal=ordinal,price=price,date=date,
                notes={key:sha256(notes[key].encode()).hexdigest() if key in notes else None for key in refs},
                after_filing=future,source_price=comparison(price,rec['sec_price']),
                vendor_price=comparison(price,row['transactionpricepershare']),vendor_date=date==row['transactiondate'])

def cases(folder):
    manifest=read(folder/'分年清单.json')
    policy=read(folder/'规则与范围.json')
    check(manifest['policy']==sha(folder/'规则与范围.json') and policy['plan']==sha(PLAN)
          and policy['program']==sha(PROGRAM) and policy['prior_sha']==PRIOR,'source binding')
    prior_path=Path(policy['prior'])
    prior=read(prior_path)
    check(sha(prior_path)==PRIOR and sha(Path(prior['detail']))==prior['detailed_sha256'],'source exceptions')
    expected=read(Path(prior['detail']))['exceptions']
    rows=[]
    for y,h in manifest['years'].items():
        p=folder/y/'对账.json'
        f=folder/y/'异常.json'
        check(sha(p)==h and read(p)['policy']==manifest['policy'] and sha(f)==read(p)['details'],'detail '+y)
        rows.extend(read(f)['cases'])
    keys=prior['exception_key_layout']
    check(sorted([[r[k] for k in keys] for r in rows])==sorted([r for r in expected if r[1][:4] in manifest['years']]),'exception identities')
    return sorted(rows,key=lambda x:tuple(x[k] for k in keys)), keys

def run(folder,online):
    guard(OUT,1<<30)
    folder=folder.resolve()
    check(folder==BASE or (folder.parent==BASE/'试验' and folder.is_dir()),'scope')
    rows,keys=cases(folder)
    bundle=sha(folder/'分年清单.json')
    dest=OUT/bundle[:16]
    dest.mkdir(parents=True,exist_ok=True)
    cfg=dict(rule=RULES,version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),folder=str(folder),
             manifest=bundle,trial=folder!=BASE,expected=len(rows),key=keys,prior=PRIOR)
    policy=save_new(dest/'规则与范围.json',cfg)
    files=sorted({relative(r) for r in rows if r['sec']})
    missing={}
    by_document={relative(r):r for r in rows if r['sec']}
    alternatives={}
    for rel in files:
        path=RAW/rel
        if not path.exists():
            alternative=index_source(by_document[rel])
            if alternative:
                alternatives[rel]=alternative
                continue
        if not path.exists():
            if not online:
                missing[rel]='NOT_CACHED'
                continue
            try:
                time.sleep(0.65)
                fetch(rel)
            except (urllib.error.URLError,TimeoutError,ConnectionError) as exc:
                status=getattr(exc,'code',None)
                problem=dict(rel=rel,at=now(),error=type(exc).__name__,http=status,
                             retry_after=exc.headers.get('Retry-After') if status else None)
                save_new(dest/('失败-'+str(time.time_ns())+'.json'),problem)
                missing[rel]=status or type(exc).__name__
                if status in (401,403,429) or problem['retry_after']:
                    online=False
                elif status in (502,503,504) and online:
                    alternate=index_source(by_document[rel],True)
                    if alternate:
                        alternatives[rel]=alternate
                        del missing[rel]
                continue
        meta=read(path.with_suffix('.txt.json'))
        check(meta['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and sha(path)==meta['sha256']
              and path.stat().st_size==meta['bytes'],'raw filing evidence')
    results=[]
    for row in rows:
        item=dict(key=[row[k] for k in keys],link=row['linkage'])
        if not row['sec']:
            item['status']='UNLINKED'
        else:
            rel=relative(row)
            item['document']=rel
            if rel in missing:
                item['status']='DOCUMENT_UNAVAILABLE'
            else:
                path,header,extra=alternatives.get(rel,(RAW/rel,None,{}))
                item.update(sha256=sha(path),receipt=sha(path.with_suffix(path.suffix+'.json')),
                            header_source='SEC_INDEX' if header else 'COMPLETE_SUBMISSION',
                            document=str(path.relative_to(RAW)),**extra)
                try:
                    item.update(parse(row,path.read_bytes(),online,header))
                except ET.ParseError:
                    item['status']='PARSE_REVIEW'
        results.append(item)
    totals=dict(Counter(item['status'] for item in results))
    check(sum(totals.values())==len(rows) and sha(SCRIPT)==cfg['program'],'result count')
    data=dict(policy=policy,totals=totals,expected_documents=len(files),missing=missing,
              cases=results,published=False,corrections=0)
    tag=sha256(str((sorted(missing.items()),[(r['key'],r['status'],r.get('digest')) for r in results])).encode()).hexdigest()[:16]
    path=dest/('原件核对-'+tag+'.json')
    save_new(path,data)
    print(path,totals,len(files)-len(missing),'/',len(files))

if __name__=='__main__':
    check(set(sys.argv[1:])<=set(['--fetch','--trial']),'use --fetch or --trial')
    scope=BASE
    if '--trial' in sys.argv:
        path,=[p for p in (BASE/'试验').glob('*/分年清单.json')
               if read(p.parent/'规则与范围.json')['index']==str(INDEX)]
        scope=path.parent
    with external_output_lock(M/'申报.lock'):
        run(scope,'--fetch' in sys.argv)
