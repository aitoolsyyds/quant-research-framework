"""Read standalone financial instances and multi-document inline XBRL under one SEC accession."""
from collections import Counter,defaultdict
from decimal import Decimal
from io import BytesIO
import hashlib
import json
from pathlib import Path
import re
from xml.etree import ElementTree as ET
from center import M,V,guard,read,check,sha,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from fiscal_submissions import OUT as SUB, POLICY as PRIOR, scope,split,verify,DOC,RAW
from fiscal_xml_recheck import X, CUR, TAX, inspect

SCRIPT=Path(__file__)
OUT=WORK/'附件金额核对'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='定位独立 XBRL 实例与多文档行内附件中的期末总资产，识别币种、零值、主体差异和修订。',
 输入='同一申报号的完整提交包、原始主文档、季度数据定位和试算引用。仅在同一提交包内链接封面上下文与附表。',
 输出='逐项原件位置与上下文、合并范围、单位、精度、数值关系、主体、元数据与文件数差异。',
 判断规则='仅接受标准资产标签、相同主体与期末、无分部和无情景、单一货币的金额。缺失、零值、重复冲突、版本与同数不同币种分别登记。只进行原始数值比较。',
 核验依据='按命名空间识别独立实例，补核同一申报内的多个行内文档。季度包、实例及行内均属 SEC 同源。',
 容差='标签数值以十进制精确比较，保留申报精度。不放宽差异、不自动换汇。',
 独立验收='另从原件按附件和主体独立检查，比较可见报表与版本。同源一致不计为独立来源通过。',
 完成条件='逐申报列出覆盖和差异，保留报告主体、表头、证券身份和原文数量等未决项，不自动应用更正。')

def envelope(text):
    value=text.strip()
    for tag in (b'XML',b'XBRL'):
        if value.startswith(b'<'+tag+b'>') and value.endswith(b'</'+tag+b'>'):
            value=value[len(tag)+2:-(len(tag)+3)].strip()
    return value.removeprefix(b'\xef\xbb\xbf')

def instance(blob,j):
    facts=[]
    flags=Counter()
    dei=defaultdict(set)
    if re.search(br'<!ENTITY\b',blob,re.I):
        return facts,{'entity_review':1},{}
    stack=[{}]
    pending={}
    contexts=defaultdict(list)
    units=defaultdict(list)
    try:
        tree=ET.iterparse(BytesIO(blob),events=('start','end','start-ns'))
        for event,el in tree:
            if event=='start-ns':
                pending[el[0]]=el[1]
            elif event=='start':
                stack.append(stack[-1]|pending if pending else stack[-1])
                pending={}
            else:
                ns=stack.pop()
                if el.tag==X+'measure':
                    prefix,_,code=(el.text or '').strip().partition(':')
                    el.set('_ccy',code if ns.get(prefix)==CUR and re.fullmatch('[A-Z]{3}',code) else '')
                if el.tag==X+'unit' and el.get('id'):
                    units[el.get('id')].append(el[0].get('_ccy') if len(el)==1 and el[0].tag==X+'measure' else None)
                if el.tag==X+'context' and el.get('id'):
                    contexts[el.get('id')].append(el)
        root=tree.root
    except ET.ParseError:
        return facts,{'xml_review':1},{}
    if root.tag!=X+'xbrl':
        return facts,{'not_instance':1},{}
    for tag in root:
        namespace,_,field=tag.tag.lstrip('{').partition('}')
        if re.fullmatch(r'https?://xbrl\.sec\.gov/dei/[\d-]+',namespace) and field in (
              'EntityCentralIndexKey','EntityRegistrantName','DocumentPeriodEndDate','DocumentType','AmendmentFlag',
              'EntityReportingCurrencyISOCode','TradingSymbol'):
            dei[field].add((tag.text or '').strip())
        if field!='Assets' or not re.fullmatch(TAX,namespace):
            continue
        key=tag.get('contextRef')
        if len(contexts[key])!=1:
            flags['invalid_context']+=1
            continue
        ctx=contexts[key][0]
        ids=ctx.findall(X+'entity/'+X+'identifier')
        days=ctx.findall(X+'period/'+X+'instant')
        if len(ids)!=1 or ids[0].get('scheme') not in ('http://www.sec.gov/CIK','https://www.sec.gov/CIK') or \
          not re.fullmatch('[0-9]{1,10}',(ids[0].text or '').strip()) or (ids[0].text or '').strip().zfill(10)!=j['cik']:
            flags['other_or_unproved_cik']+=1
            continue
        if len(days)!=1 or (days[0].text or '').strip()!=j['reportperiod']:
            flags['other_period']+=1
            continue
        currency=units[tag.get('unitRef')]
        text=(tag.text or '').strip()
        if len(currency)!=1 or not currency[0] or len(tag) or tag.get('{http://www.w3.org/2001/XMLSchema-instance}nil') in ('1','true') \
         or not re.fullmatch(r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)',text):
            flags['unknown_value_or_unit']+=1
            continue
        dims=[(q.get('dimension'),(q.text or '').strip()) for q in ctx.iter() if q.get('dimension')]
        separate=bool(dims) or any(q.tag in (X+'segment',X+'scenario') for q in ctx.iter())
        facts.append(dict(context=key,unit=currency[0],number=text,decimals=tag.get('decimals'),dimensional=separate,
                      members=[list(pair) for pair in dims],concept=tag.tag))
    return facts,dict(flags),{k:sorted(v) for k,v in dei.items()}

def plain(b):
    content=envelope(b).replace(b'\r\n',b'\n').strip()
    if value_document:=re.fullmatch(br'(?s)<DOCUMENT>\n((?:<[^>]+>[^\n]*\n)+?)<TEXT>\s*(.*?)\s*</TEXT>\s*</DOCUMENT>',content):
        content=value_document[2]
    return re.sub(br'(?i)<script type="text/javascript"\s+src="/[A-Za-z0-9_./-]+"></script>(?=</body>)',b'',content)

def inspect_bundle(raw,j):
    # Original filing and independent requests can differ by transport wrappers.
    main=Path(read(DOC/'逐件'/(j['accession']+'.json'))['original']['source']).read_bytes()
    inline=[]
    combined=[]
    instances=[]
    primary='MISSING'
    tables=[]
    for info,chunk in split(raw):
        name=info['filename']
        if name==j['document'] and info['type']==j['form']:
            primary='SAME' if envelope(chunk)==main.strip() else 'NORMALIZED_EQUAL' if plain(chunk)==plain(main) else 'REVIEW'
        lower=name.lower()
        body=envelope(chunk)
        if lower.endswith(('.htm','.html','.xhtml')) and info['type'] not in ('XML','GRAPHIC'):
            if re.search(br'(?i)total(?:\s|&nbsp;|<[^>]{1,250}>){1,24}assets\b',body):
                tables.append(name)
            if b'inlineXBRL' in body:
                inline.append(name)
                combined.append(re.sub(br'^<\?xml[^>]*\?>',b'',body).strip())
        if lower.endswith('.xml') and re.search(br'(?i)<(?:[\w.-]+:)?xbrl[\s>]',body[:15000]):
            rows,flags,meta=instance(body,j)
            instances.append(dict(file=name,sha256=info['sha256'],rows=rows,flags=flags,meta=meta))
    ix,issues=inspect(b'<filing>'+b'\n'.join(combined)+b'</filing>',j) if inline else ([],{})
    whole={(r['unit'],Decimal(r['number'])) for i in instances for r in i['rows'] if not r['dimensional']}
    extra={(r['unit'],Decimal(r['number'])) for r in ix if not r['dimensional']}
    both=whole|extra
    if len(both)>1:
        status='SOURCE_CONFLICT'
    elif not both:
        status='MISSING'
    else:
        ccy,val=next(iter(both))
        status='PACKAGE_DIFFERENCE' if ccy!=j['unit'] or val!=Decimal(j['amount']) else (
          'CURRENCY_HISTORY' if ccy!=j['currency'] else 'SAME_ARCHIVE' if val==Decimal(j['assets']) else 'NUMBER_REVIEW')
    return dict(instances=instances,inline_files=inline,inline_values=ix,inline_flags=issues,
                methods='BOTH' if whole and whole==extra else 'XML' if whole and not extra else
                'INLINE' if extra and not whole else 'DIFFER' if both else 'NONE',
                primary=primary,table_leads=tables,status=status,eligible=False)

def controls():
    j=dict(cik='0000000007',reportperiod='2016-03-31')
    s=f"""<q:xbrl xmlns:q="{X[1:-1]}" xmlns:c="{CUR}" xmlns:g="http://fasb.org/us-gaap/2016-01-31">
     <q:unit id="usd"><q:measure>c:USD</q:measure></q:unit>
     <q:context id="a"><q:entity><q:identifier scheme="http://www.sec.gov/CIK">7</q:identifier></q:entity>
     <q:period><q:instant>2016-03-31</q:instant></q:period></q:context>
     <g:Assets contextRef="a" unitRef="usd" decimals="-3">0</g:Assets></q:xbrl>"""
    def read_rows(text):
        return instance(text.encode(),j)[0]
    check(read_rows(s)[0]['number']=='0' and not read_rows(s)[0]['dimensional'],'zero')
    check(read_rows(s.replace('</q:entity>','<q:segment/></q:entity>'))[0]['dimensional'],'scope')
    for a,b in [('>7<','>8<'),('03-31','03-30'),('c:USD','x:USD'),('>0<','><'),('fasb.org','example.com')]:
        check(not read_rows(s.replace(a,b)),'invalid fact')
    check(envelope(b'<XML>\nabc\n</XML>')==b'abc' and plain(b'a')!=plain(b'b'),'wrapper')

def run():
    controls()
    guard(OUT,4<<30)
    folder=OUT/'逐件'
    folder.mkdir(parents=True,exist_ok=True)
    cfg=scope()
    check(read(SUB/'范围.json')==cfg,'scope')
    jobs=read(DOC/'范围.json')['jobs']
    rule=save_new(OUT/'规则.json',dict(policy=POLICY,program=sha(SCRIPT),xml=sha(SCRIPT.with_name('fiscal_xml_recheck.py')),
               version=RULE,snapshot=V,plan=sha(PLAN),scope=sha(SUB/'范围.json')))
    refs={}
    counts,methods,months,primary=Counter(),Counter(),Counter(),Counter()
    for k,j in cfg['targets'].items():
        p=SUB/'逐件'/(k+'.json')
        dest=folder/(k+'.json')
        if not p.exists():
            check(not dest.exists(),'missing receipt')
            continue
        path=RAW/j['relative']
        check(read(p)['rule']==sha(SUB/'范围.json') and read(p)['source']==verify(path,jobs[k]),'submission')
        if not dest.exists():
            result=inspect_bundle(path.read_bytes(),jobs[k])
            save_new(dest,dict(rule=rule,evidence=sha(p),accession=k,result=result))
        item=read(dest)
        check(item['rule']==rule and item['evidence']==sha(p) and item['accession']==k and not item['result']['eligible'],'reference')
        out=item['result']
        counts[out['status']]+=1
        methods[out['methods']]+=1
        primary[out['primary']]+=1
        months[out['status']]+=len(jobs[k]['months'])
        refs[k]=sha(dest)
    tag=hashlib.sha256(json.dumps(refs,sort_keys=True).encode()).hexdigest()[:16]
    print(save_new(OUT/('汇总-'+tag+'.json'),dict(rule=rule,records=refs,counts=dict(counts),methods=dict(methods),
         months=dict(months),primary=dict(primary),missing=sorted(set(cfg['targets'])-set(refs)),eligible=False)),
         len(refs),dict(counts),dict(methods),dict(months),dict(primary))

if __name__=='__main__':
    with external_output_lock(M/'分母附件金额.lock'):
        run()
